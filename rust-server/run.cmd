@echo off
set "PATH=<dev-user-windows>\.cargo\bin;%PATH%"
cd /d "%~dp0"
rem ??????????? 8288?token ????? STT_RUST_TOKEN
set "STT_RUST_PORT=8288"
if not defined STT_RUST_TOKEN set "STT_RUST_TOKEN=conformance-rust-ref-token"
target\release\stt-hub-server.exe
