import redis
from typing_extensions import TypedDict, Dict, Any, Annotated,Optional
from langgraph.graph import StateGraph
from langgraph.types import Command
from langgraph.runtime import Runtime
import threading
import time
from langchain_core.runnables.config import RunnableConfig

from dataclasses import dataclass
# Redis client
r = redis.Redis(host="localhost", port=6379, decode_responses=True)
STREAM_NAME = "requests"

def add(left,right):
    return left+right

# ---- State Definition ----
class RequestEntry(TypedDict):
    id: str
    data: Dict[str, Any]

@dataclass
class ContextSchema(TypedDict):
    respond:bool =False

@dataclass
class AgentState(TypedDict):
    last_id: str
    # Automatically append new RequestEntry items into this list
    requests: Annotated[list[RequestEntry], add]
    selected_request:Optional[int] = None
    # response:bool = True

# Initialize state
shared_state: AgentState = {"last_id": "0", "requests": [], "selected_request": None, "response": False}
state_lock = threading.Lock()

# ---- Background Listener (not a node) ----
def background_listener(graph):
    last_id = "0"
    config = RunnableConfig(configurable={"thread_id": "59b45b07-4bad-4893-9aec-79278dc34a46"})  # trace tag
    
    while True:
        try:
            messages = r.xread({STREAM_NAME: last_id}, block=0, count=50)
            if messages:
                for stream, entries in messages:
                    for entry_id, fields in entries:
                        graph.update_state(
                            values={
                                "requests": [{"id": entry_id, "data": fields}],
                                "last_id": entry_id
                            },
                            config=config   # 👈 traced in LangSmith
                        )
                        last_id = entry_id
            time.sleep(0.1)
        except Exception as e:
            print("Listener error:", e)
            time.sleep(1)

# def stream_listener(state: AgentState) -> AgentState:
#     """Poll Redis for new messages and return them for accumulation."""
#     last_id = state.get("last_id", "0")
#     messages = r.xread({STREAM_NAME: last_id}, block=0, count=50)

#     new_requests: list[RequestEntry] = []
#     if messages:
#         for stream, entries in messages:
#             for entry_id, fields in entries:
#                 new_requests.append({"id": entry_id, "data": fields})
#                 state["last_id"] = entry_id

#     if new_requests:
#         return {
#             "last_id": state["last_id"],
#             "requests": new_requests
#         },Command(goto="listener")   # 👈 re-enter listener

#     return Command(goto="listener")


def responder(state:AgentState,runtime: Runtime[ContextSchema]):
    selected_request_id = state.get('selected_request',None)
    if runtime.context['respond']:
        if selected_request_id is not None:
            selected_request = state['requests'][selected_request_id]
            response_stream_id = selected_request['data']['reply_to']
            r.xadd(response_stream_id,{'response':'Yes'})
            return {}
            # return Command(goto="responder")
    # return Command(goto=".responder")
    return {}
    


builder = StateGraph(AgentState,context_schema=ContextSchema)
# builder.add_node("listener", stream_listener)
builder.add_node(responder)
# builder.set_entry_point("listener")
builder.set_entry_point("responder")
# builder.add_edge("listener", "listener")  # loop forever

graph = builder.compile()
listener_thread = threading.Thread(target=background_listener, args=(graph,), daemon=True)
listener_thread.start()

# state: AgentState = {"last_id": "0", "requests": []}
# # while True:
# graph.invoke({.})
