# Contributing

Thanks for looking at Ledgerline. The core is intentionally
dependency-free Python (stdlib only) so it runs anywhere.

## Setup

```bash
git clone <this-repo>
cd event-driven-order-platform
python3 -m unittest discover -s tests   # no installs needed
python3 demo.py
```

## Guidelines

- Keep the core stdlib-only; optional adapters go behind
  `requirements.txt` and must not be imported by core modules.
- Add a test for every behaviour change; tests must be deterministic
  (inject clocks/sleepers instead of sleeping).
- Type hints on public functions; docstrings where the *why* is not
  obvious from the code.
- Run `make test` before opening a pull request.
