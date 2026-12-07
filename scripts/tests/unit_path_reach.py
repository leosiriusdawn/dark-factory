"""Whether a systemd unit's ``Environment=PATH=`` reaches the user-installed ``uv``.

The fleet units spell an absolute PATH for the operator's own home, so asking
``shutil.which`` on it answers for the machine running the test, which on a
verify host is another user's home. What the units need is the shape: an entry
for the directory uv's standalone installer writes to.
"""

UV_INSTALL_DIR = '/.local/bin'


def reaches_user_installed_uv(path_assignment: str) -> bool:
    return any(entry.endswith(UV_INSTALL_DIR) for entry in path_assignment.removeprefix('PATH=').split(':'))
