"""Access errors shared by the project and temporary delegation policies."""


class AccessDenied(Exception):
    """No visible record. Never include the requested ID or a token in the error."""


class InvalidToken(Exception):
    pass
