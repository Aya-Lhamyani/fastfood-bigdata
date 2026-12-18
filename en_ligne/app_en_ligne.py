# Point d'entrée de la version en ligne (Streamlit Community Cloud)
"""Version en ligne : la même interface, sur une copie des résultats (dossier donnees)."""
import os
import runpy
import sys
from pathlib import Path

ICI = Path(__file__).resolve().parent
INTERFACE = ICI.parent / "interface"

os.environ["FASTFOOD_COPIE"] = str(ICI / "donnees")
if str(INTERFACE) not in sys.path:
    sys.path.insert(0, str(INTERFACE))
runpy.run_path(str(INTERFACE / "app.py"), run_name="__main__")
