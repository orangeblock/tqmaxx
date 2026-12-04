# Task Queue City

An interactive, browser-based simulation of an asynchronous task queue stack, meant for learning how the parts behave when things go wrong.

Stack modelled: **Celery 5.7 + RabbitMQ 4.4 + Redis 8**, built up phase by phase (see [docs/PLAN.md](docs/PLAN.md)). Every behaviour is tied to a documentation source or a declared assumption in [docs/semantics.md](docs/semantics.md).

Plain ES modules, no build step, so it can be served by GitHub Pages as-is.

```bash
python3 scripts/serve.py 5173   # then open http://localhost:5173
node --test                   # headless tests, one per documented rule
```
