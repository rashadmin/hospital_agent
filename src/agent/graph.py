import redis
from typing_extensions import TypedDict, Dict, Any, Annotated
from langgraph.graph import StateGraph
from langgraph.types import Command

# Redis client
r = redis.Redis(host="localhost", port=6379, decode_responses=True)
STREAM_NAME = "requests"

def add(left,right):
    return left+right

# ---- State Definition ----
class RequestEntry(TypedDict):
    id: str
    data: Dict[str, Any]


class AgentState(TypedDict):
    last_id: str
    # Automatically append new RequestEntry items into this list
    requests: Annotated[list[RequestEntry], add]



# ---- Node: Listener ----
def stream_listener(state: AgentState) -> AgentState:
    """Poll Redis for new messages and return them for accumulation."""
    last_id = state.get("last_id", "0")
    messages = r.xread({STREAM_NAME: last_id}, block=0, count=50)

    new_requests: list[RequestEntry] = []
    if messages:
        for stream, entries in messages:
            for entry_id, fields in entries:
                new_requests.append({"id": entry_id, "data": fields})
                state["last_id"] = entry_id

    if new_requests:
        return {
            "last_id": state["last_id"],
            "requests": new_requests
        },Command(goto="listener")   # 👈 re-enter listener

    # nothing new, just loop again
    return Command(goto="listener")


# ---- Build Graph ----
builder = StateGraph(AgentState)
builder.add_node("listener", stream_listener)
builder.set_entry_point("listener")
# builder.add_edge("listener", "listener")  # loop forever

graph = builder.compile()


# state: AgentState = {"last_id": "0", "requests": []}
# # while True:
# graph.invoke(state)
