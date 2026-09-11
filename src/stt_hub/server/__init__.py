"""M1 facade HTTP package.

The pre-PoC Control Plane that used to live in ``server/app.py`` (together with
its internal Worker scheduler) was moved to ``legacy/prototype/server/app.py``
during WP0; see ``legacy/README.md``. The M1 public facade API is implemented in
a later work package (WP2) and will not re-expose any worker register/heartbeat/
claim/lease endpoints.
"""
