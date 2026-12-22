from suffix import validate_suffix

for start in [0, 1, 9, 784, 1567, 1568]:
    values = list(range(start, 1568))
    validate_suffix(values, start)
    cases = [values + [1568], None, {}, "9", False]
    if values:
        cases += [values[1:], values[::-1] + values[:1]]
        cases += [[x] + values[1:] for x in (
            bool(start), float(start), str(start), -1, 2**64, start + 1)]
    for case in cases:
        try:
            validate_suffix(case, start)
        except ValueError:
            continue
        raise RuntimeError(case)
    print(start, len(cases), "rejected")
