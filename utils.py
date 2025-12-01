import pathlib

def get_project_root(number = 0):
    root = pathlib.Path(__file__).resolve().parents[number]
    return root