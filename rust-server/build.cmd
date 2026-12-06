@echo off
rem Print the artifact timestamp after building.
rem Reason: "ran a stale exe and saw all green" fooled me three times this round --
rem mutated source not rebuilt, restored source not rebuilt, and a failed build that
rem kept going. Without a timestamp, verification is a guess about which binary ran.
rem NOTE: this file must stay ASCII-only; cmd.exe reads it in the OEM codepage.
set "PATH=<dev-user-windows>\.cargo\bin;%PATH%"
call "C:\BuildTools\VC\Auxiliary\Build\vcvars64.bat" >nul 2>&1
cd /d "%~dp0"
cargo build --release %*
if errorlevel 1 (
  echo BUILD FAILED - do not verify against the old exe
  exit /b 1
)
for %%F in (target\release\stt-hub-server.exe) do echo exe: %%~tF  %%~zF bytes
