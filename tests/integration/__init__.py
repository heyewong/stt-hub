"""J4 integration tests (real broker + real Server process).

A package (unlike ``tests/server``) so pytest imports this directory's
``conftest`` as ``integration.conftest``: several older test modules do
``import conftest`` to reach the egress guard's thread-local, and a nested
conftest imported under the bare name ``conftest`` would shadow the root one.
"""
