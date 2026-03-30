@echo off
title Options Flow PRO - Combined Intelligence
echo ==========================================
echo   OPTIONS FLOW PRO
echo   Backend: 9080 | Frontend: 9000
echo ==========================================
echo.

cd /d "%~dp0"

echo Installing dependencies...
cd backend
pip install -r requirements.txt -q
cd ..

echo.
echo Starting Backend on port 9080...
start "Backend PRO" cmd /k "cd backend && python -m uvicorn app:app --host 0.0.0.0 --port 9080 --reload"

timeout /t 3 /nobreak > nul

echo Starting Frontend on port 9000...
start "Frontend PRO" cmd /k "cd frontend && python -m http.server 9000"

timeout /t 2 /nobreak > nul

echo Opening browser...
start http://localhost:9000

echo.
echo ==========================================
echo PRO is running!
echo.
echo Backend:  http://localhost:9080
echo Frontend: http://localhost:9000
echo API Docs: http://localhost:9080/docs
echo ==========================================
echo.
pause
