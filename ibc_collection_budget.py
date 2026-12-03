"""Fair collection rounds that reuse time left by completed chains."""
import os
import time
from pathlib import Path


def collect_with_budget(work, attempt, pending, budget, label, describe=str):
    if budget <= 0:
        raise ValueError('Invalid collection budget')
    deadline = time.monotonic() + budget
    work = list(work)
    active = list(work)
    failed, errors = set(), []
    while active and time.monotonic() < deadline:
        round_start = time.monotonic()
        for index, item in enumerate(active):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                attempt(item, remaining / (len(active) - index))
            except TimeoutError:
                pass  # The checkpoint decides whether another round is needed.
            except Exception as exc:
                failed.add(index)
                errors.append(f'{describe(item)}: {exc}')
        active = [item for index, item in enumerate(active)
                  if index not in failed and pending(item)]
        failed.clear()
        # A collector returning immediately without progress must not spin.
        if time.monotonic() - round_start < 0.01:
            break
        if active and time.monotonic() < deadline:
            print(f'{label}: redistributing remaining time to '
                  + ', '.join(map(describe, active)), flush=True)
    incomplete = [describe(item) for item in work if pending(item)]
    message = (f'{label}: INCOMPLETE — ' + ', '.join(incomplete)
               if incomplete else f'{label}: complete')
    print(message, flush=True)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with Path(summary).open('a', encoding='utf-8') as stream:
            stream.write(message + '\n\n')
    if errors or incomplete:
        raise RuntimeError('\n'.join(errors + ([message] if incomplete else [])))
