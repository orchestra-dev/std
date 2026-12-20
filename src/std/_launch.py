from os import environ, posix_spawnp
from sys import argv

if __name__ == "__main__":
    _, locale, program, *args = argv
    if locale == "absent":
        _ = environ.pop("LC_ALL")
    elif locale == "empty":
        environ.update(LC_ALL="")
    _ = posix_spawnp(program, (program, *args), environ, setpgroup=0)
