import sys

from _common import Evidence, auth

if __name__ == "__main__":
    auth() if "--auth" in sys.argv else Evidence()
