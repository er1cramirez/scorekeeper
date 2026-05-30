@echo off
REM Scorekeeper — Script de inicio para Windows
REM Instala dependencias y arranca el servidor local

cd /d "%~dp0"

echo Scorekeeper — Torneo de Robots Futbol
echo =========================================

REM Check Python
where python >nul 2>nul
if errorlevel 1 (
    echo Python no encontrado. Instalalo desde https://python.org
    pause
    exit /b 1
)

REM Create virtual environment if needed
if not exist "venv" (
    echo ^> Creando entorno virtual...
    python -m venv venv
)

call venv\Scripts\activate.bat

echo ^> Instalando dependencias...
pip install -q -r requirements.txt

echo.
echo Servidor iniciando en: http://localhost:8000
echo.
echo   Vista de cancha:    http://localhost:8000/field
echo   Tablet arbitro:     http://localhost:8000/score
echo   Panel admin:        http://localhost:8000/
echo   Rankings:           http://localhost:8000/rankings
echo.
echo   Desde otros dispositivos: reemplaza localhost con la IP de esta PC
echo.
echo   Ctrl+C para detener.
echo.

uvicorn main:app --host 0.0.0.0 --port 8000 --reload

pause