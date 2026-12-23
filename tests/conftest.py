"""Gating for the tests that need something this repo does not contain.

Each gated marker names a flag, and the flag is the only thing that selects it. The alternative —
letting a test probe for what it needs and skip when it is missing — reports a green suite in the
state hardest to tell apart from a passing one, which is the state where nothing ran at all.
"""

GATED_MARKERS = {
    'local_stack': 'the compose stack under tests/local-stack',
}
"""Marker name to what its tests need. Each marker's registration with pytest and its flag come from
here, so a marker declared here is always gated."""


def selecting_flag(marker):
    """The flag that selects a gated marker's tests.

    Args:
        marker: A name in `GATED_MARKERS`.

    Returns:
        The flag, such as `--run-local-stack` for `local_stack`.
    """
    return f'--run-{marker.replace("_", "-")}'


def pytest_addoption(parser):
    """Add each gated marker's flag.

    Args:
        parser: Pytest's option parser.
    """
    for marker, needs in GATED_MARKERS.items():
        parser.addoption(
            selecting_flag(marker),
            action='store_true',
            default=False,
            help=f'Run the tests marked `{marker}`. They need {needs}.',
        )


def pytest_configure(config):
    """Register each gated marker, so `pytest --markers` lists it with its flag.

    Args:
        config: The active pytest configuration.
    """
    for marker, needs in GATED_MARKERS.items():
        config.addinivalue_line('markers', f'{marker}: needs {needs}. Deselected unless {selecting_flag(marker)} is passed.')


def pytest_collection_modifyitems(config, items):
    """Deselect every gated test whose flag was not passed.

    Deselected rather than skipped. A skip is what a test reports once it has started and found it
    cannot run, which is the runtime probe this file exists to avoid. Deselection is decided from
    the flag before anything runs.

    Args:
        config: The active pytest configuration, holding the flags as parsed.
        items: Collected tests, narrowed in place to the ones that will run.
    """
    selected = []
    deselected = []
    for item in items:
        gates = [marker for marker in GATED_MARKERS if marker in item.keywords]
        if any(not config.getoption(selecting_flag(marker)) for marker in gates):
            deselected.append(item)
        else:
            selected.append(item)

    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected
