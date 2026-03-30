# Hospital Agent

> A reactive agent system built with LangGraph that processes requests from Redis streams.

## 🧠 Overview

This project implements a reactive agent designed to operate within a distributed system. It leverages LangGraph to manage conversational state and task processing, while integrating with Redis streams to asynchronously receive and queue requests. The agent's primary purpose is to listen for incoming tasks, process them according to its defined graph logic, and conditionally send responses back, making it suitable for event-driven architectures.

## 🔨 What I Built

The core of this project is a LangGraph stateful graph that acts as an intelligent agent. It is capable of:

-   **Asynchronous Request Handling:** Continuously listens for new requests from a designated Redis stream using a background thread, ensuring non-blocking operation.
-   **State Management:** Utilizes LangGraph's `StateGraph` to maintain and update the agent's internal state, including a queue of incoming requests.

-   **Conditional Response Generation:** Features a `responder` node that intelligently decides whether to formulate and send a response based on the current context and processing status.
-   **Modular Agent Design:** The agent's public interface is clearly defined, exposing the main graph object for easy integration into other applications.

## 💭 Thought Process

My approach to building this agent focused on creating a robust and reactive system. I chose LangGraph because of its powerful state management and ability to define complex, multi-step agent behaviors. Integrating with Redis streams was a key decision to enable a distributed, event-driven architecture, allowing the agent to passively listen for tasks rather than being actively polled. To achieve this, I decided to use a background thread for continuous Redis stream consumption, feeding events into the LangGraph state. This bypasses the typical direct LangGraph node invocation for initial data ingestion, making the agent truly reactive.

A challenge encountered was ensuring careful state management and thread synchronization, especially when mixing background threads with the main LangGraph runtime. While the `state_lock` was introduced, its consistent application across all state modifications required careful consideration to prevent race conditions. Another interesting aspect was designing the `responder` node to make context-aware decisions about sending responses, adding a layer of intelligence to the agent's output.

## 🛠️ Tools & Tech Stack

| Layer           | Technology        |
|-----------------|-------------------|
| Language        | Python 3.x        |
| Framework       | LangGraph         |
| Core Libraries  | LangChain_Core    |
| Messaging       | Redis             |
| Utilities       | typing_extensions |
| Concurrency     | threading, time   |
| Data Structures | dataclasses       |
| Testing         | pytest, AnyIO     |
| Tracing         | LangSmith         |

## 🚀 Getting Started

### Prerequisites
- Python >= 3.x
- Redis server running (default: `localhost:6379`)

### Installation

```bash
git clone https://github.com/rashadmin/hospital_agent.git
cd hospital_agent
pip install -r requirements.txt
```

### Run

To run the agent, you would typically execute the main graph file. Ensure your Redis server is active.

```bash
python -m src.agent
```

### Testing

The project includes both unit and integration tests.

```bash
pytest
```

## 📖 Usage

The agent listens for requests on a Redis stream named 'requests'. You can interact with it by pushing messages to this stream.

### Example: Pushing a Request to Redis

```python
import redis
import json
import time

r = redis.Redis(host='localhost', port=6379, db=0)

# Example request
request_data = {
    "task_id": "12345",
    "prompt": "Summarize the patient's medical history for the last month.",
    "patient_id": "P001"
}

# Push the request to the 'requests' stream
r.xadd('requests', {'data': json.dumps(request_data)})
print(f"Sent request: {request_data}")

# You might need to wait for the agent to process and potentially respond
time.sleep(5)
# You would then check for responses in a designated response stream or log
```

### Example: Invoking the Graph Programmatically (for testing/direct interaction)

```python
import asyncio
from src.agent.graph import graph # Assuming graph is directly importable

async def main():
    # Example input for direct invocation
    result = await graph.ainvoke({"requests": [{"task_id": "67890", "content": "Process this item."}]})
    print(result)

if __name__ == "__main__":
    asyncio.run(main())
```

## 📚 Resources

-   [LangGraph Documentation](https://langgraph.readthedocs.io/en/latest/) — Agent framework
-   [LangChain Expression Language (LCEL) Config](https://python.langchain.com/docs/expression_language/config/) — Configuration for LangChain components
-   [Redis Streams Documentation](https://redis.io/docs/latest/develop/data-structures/streams/) — Redis data structure for messaging
-   [Python `threading` Documentation](https://docs.python.org/3/library/threading.html) — Python's threading module
-   [Pytest Documentation](https://docs.pytest.org/en/latest/) — Python testing framework
-   [AnyIO Documentation](https://anyio.readthedocs.io/en/stable/) — Asynchronous I/O bridge
-   [LangSmith Testing Documentation](https://docs.smith.langchain.com/tracing/testing/) — LangSmith integration for testing

## 📄 License

MIT © [rashadmin](https://github.com/rashadmin)
