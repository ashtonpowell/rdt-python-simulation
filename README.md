# RDT Python Simulation

A Python-based simulation of a Reliable Data Transfer (RDT) protocol over an unreliable network channel. This project models core networking concepts such as flow control, data integrity, and error handling by implementing sender and receiver communication logic that copes with packet loss, corruption, delays, and out-of-order delivery.

## Features

- **Reliable Data Transfer Layer:** Implements sender/receiver logic to ensure correct, in-order delivery of data over a simulated unreliable channel.
- **Unreliable Channel Simulation:** Models network behaviors like packet drops, corruption, delays, and out-of-order delivery.
- **Go-Back-N Flow Control:** Sender uses a window/buffer for managing outstanding packets and retransmissions.
- **Cumulative ACKs:** Receiver acknowledges received data to support efficient sliding window operations.
- **Timeout Handling:** Unacknowledged packets are retransmitted after configurable timeouts.

## How It Works

- The `RDTLayer` class manages reliable communication between a client and server.
- Communication channels are simulated using the `UnreliableChannel` class, which can introduce packet errors, drops, and delays.
- Data transfer proceeds in iterations, with the sender transmitting data and the receiver sending acknowledgments.
- Packet buffers and frame management ensure that only correctly received and acknowledged packets advance the window.

## Getting Started

1. Clone the repository.
2. Ensure you have Python installed.
3. Run `rdt_main.py` to start the client and server simulation.

## Main Files

- `rdt_layer.py` – Implements the reliable data transfer logic and flow control mechanisms.
- `unreliable.py` – Simulates the unreliable network channel.
- `segment.py` – Defines the data segment structure used for communication.
- `rdt_main.py` – Sets up and runs the simulation.

## Resources Used

- **Computer Networking: A Top-Down Approach** – Go-Back-N flow-control window/buffer inspired by chapter 3.4.3.

---

