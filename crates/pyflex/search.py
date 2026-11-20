import os
import sys

base = os.path.expanduser('~/.gemini/antigravity/brain/9e18f31c-c4b3-49a3-9c37-da237c1c1051')
for root, dirs, files in os.walk(base):
    for f in files:
        if f.endswith('.html'):
            print(os.path.join(root, f))
