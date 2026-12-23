#!/usr/bin/env python3
"""Convertit un .py à marqueurs '# %%' en notebook .ipynb :  python3 scripts/py2ipynb.py notebooks/partie2_rdd.py"""
import json, sys
for path in sys.argv[1:]:
    cells, cur, kind = [], [], "code"
    def flush():
        global cur
        body = "\n".join(cur).strip("\n")
        if body:
            if kind == "markdown":
                body = "\n".join(l[2:] if l.startswith("# ") else l.lstrip("#") for l in body.splitlines())
                cells.append({"cell_type": "markdown", "metadata": {}, "source": body.splitlines(True)})
            else:
                cells.append({"cell_type": "code", "metadata": {}, "execution_count": None,
                              "outputs": [], "source": body.splitlines(True)})
        cur = []
    for line in open(path, encoding="utf-8").read().splitlines():
        if line.startswith("# %%"):
            flush(); kind = "markdown" if "[markdown]" in line else "code"
        else:
            cur.append(line)
    flush()
    nb = {"cells": cells, "nbformat": 4, "nbformat_minor": 5,
          "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"}}}
    out = path.rsplit(".", 1)[0] + ".ipynb"
    json.dump(nb, open(out, "w", encoding="utf-8"), indent=1, ensure_ascii=False)
    print(out, len(cells), "cellules")
