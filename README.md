# TQ Maxx

An interactive, browser-based simulation of an asynchronous task queue stack, for educational and entertainment purposes.

Stack modelled: **Celery 5.7 + RabbitMQ 4.4 + Redis 8**. Every behaviour is tied to a documentation source or a declared assumption in [docs/semantics.md](docs/semantics.md).

Plain ES modules with no build step.

Start local server (requires `python3`):
```bash
make serve
```
Then open http://localhost:8000.

Run headless tests (requires `node`):
```
make test
```
