@echo off
REM Daily task wrapper for strategy tracking and settlement.
REM Scheduled task: CashboxStrategyTracker (Mon-Fri 15:30, Windows Task Scheduler)
REM
REM Manual run:
REM   scripts\run_strategy_tracker.cmd
REM Direct Python run:
REM   .venv\Scripts\python.exe scripts\strategy_tracker.py daily
REM Optional net-of-cost run:
REM   .venv\Scripts\python.exe scripts\strategy_tracker.py daily --cost-bps 15
setlocal
cd /d E:\cashbox
if not exist "data\strategies\logs" mkdir "data\strategies\logs"
".venv\Scripts\python.exe" "scripts\strategy_tracker.py" daily --cost-bps 15 >> "data\strategies\logs\daily.log" 2>&1
exit /b %ERRORLEVEL%
