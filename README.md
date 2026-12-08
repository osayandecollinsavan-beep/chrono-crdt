# ChronoCRDT

[![ChronoCRDT CI](https://github.com)](https://github.com)
[![License: MIT](https://shields.io)](https://opensource.org)
[![Python 3.11+](https://shields.io)](https://python.org)

**Created by Osayande Collins Avan • 2026**  
**License:** MIT

A zero-dependency, distributed, local-first collaborative state engine built in Python 3.11+, featuring the **ChronoLog** TCP Pub/Sub commit log and **Vortex** RGA Sequence CRDTs.

---

## Architecture Overview

* **`chronocrdt/protocol/`:** 14-byte binary TCP wire protocol with magic byte verification and CRC32 checksums.
* **`chronocrdt/broker/`:** Async TCP Pub/Sub broker with append-only disk storage (`.log` and `.idx` files).
* **`chronocrdt/vortex/`:** Vortex RGA sequence CRDT engine for deterministic conflict-free text replication.
* **`chronocrdt/gateway/`:** Hybrid HTTP and RFC 6455 WebSocket gateway.
* **`chronocrdt/clients/`:** Dual user interfaces including a Web Telemetry Studio and a Python Terminal TUI.

*To view the complete project documentation, full architecture diagram, and quick-start installation guide, please refer to the repository's source files [1.2.3].*
