# Railway এই ফাইলটা নিজে খুঁজে চালু করে; আসল বট exness_all.py
import os, runpy
runpy.run_path(os.path.join(os.path.dirname(os.path.abspath(__file__)), "exness_all.py"), run_name="__main__")
