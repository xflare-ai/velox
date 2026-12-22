"""One strict boundary for decoded suffixes, including JSON input."""


def validate_suffix(unused, attempted):
    if (type(attempted) is not int or not 0 <= attempted <= 1568
            or type(unused) not in (list, tuple, range)
            or len(unused) != 1568 - attempted):
        raise ValueError("unused suffix")
    for expected, value in enumerate(unused, attempted):
        if type(value) is not int or not 0 <= value < 2**64 or value != expected:
            raise ValueError("unused suffix")
