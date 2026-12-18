"""Build the guide without importing Forge or loading deployment settings."""
from pathlib import Path
from runpy import run_path

project = "Forge Data System"
release = run_path(str(Path(__file__).resolve().parents[1] / "forge" / "const.py"))["__version__"]
extensions = ["myst_parser", "sphinx_copybutton"]
myst_heading_anchors = 3
exclude_patterns = ["_build"]
html_theme = "furo"
html_title = f"Forge {release}"
html_favicon = "../forge/vis/static/favicon.png"
html_static_path = ["_static"]
html_js_files = ["local-search.js"]
html_show_sourcelink = False
html_use_index = False
html_theme_options = {
    "light_css_variables": {"color-brand-primary": "#145075", "color-brand-content": "#056178"},
    "dark_css_variables": {"color-brand-primary": "#9dd9ee", "color-brand-content": "#7fdce3"},
}
