"""Keep plotting tests independent of the desktop and Streamlit worker threads."""
import os

os.environ["MPLBACKEND"] = "Agg"
