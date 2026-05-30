#!/bin/bash
# Scorekeeper — Script de inicio
# Instala dependencias y arranca el servidor local

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

echo "Scorekeeper — Torneo de Robots Fútbol"
echo "========================================="

# Check Python
if ! command -v python3 &> /dev/null; then
  echo "Python 3 no encontrado. Instálalo desde https://python.org"
  exit 1
fi

# Install dependencies if needed
if [ ! -d "venv" ]; then
  echo "→ Creando entorno virtual..."
  python3 -m venv venv
fi

source venv/bin/activate

echo "→ Instalando dependencias..."
pip install -q -r requirements.txt

echo ""
echo "✅ Servidor iniciando en: http://localhost:8000"
echo ""
echo "  📺 Vista de cancha:    http://localhost:8000/field"
echo "  📱 Tablet árbitro:     http://localhost:8000/score"
echo "  ⚙️  Panel admin:       http://localhost:8000/"
echo "  🏆 Rankings:           http://localhost:8000/rankings"
echo ""
echo "  (Desde otros dispositivos: reemplaza 'localhost' con la IP de esta PC)"
echo ""
echo "  Ctrl+C para detener."
echo ""

uvicorn main:app --host 0.0.0.0 --port 8000 --reload
