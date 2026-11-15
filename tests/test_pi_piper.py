# SPDX-License-Identifier: GPL-3.0-or-later
"""grok-pi-piper feeds new public-inbox messages to an arbitrary command.

It runs as a post_update_hook, so it is invoked once per updated repository
during a mirror run. That makes "exits promptly when there is nothing to do" a
hard requirement: it used to read from stdin instead, which hung the whole
mirror run behind it.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from grokmirror.pi_piper import git_get_new_revs

from support import GrokTree, git, pi_message, write_script


def write_piper_config(path: Path, body: str) -> Path:
    path.write_text(body, encoding='utf-8')
    return path


def add_epoch(tree: GrokTree, epoch: int, subjects: list[str]) -> Path:
    """Mirror epoch <epoch> of mylist, holding one message per subject.

    Every epoch gets a source of its own, because public-inbox starts each
    epoch as a new history with a root commit of its own.
    """
    source = tree.source(f'mylist-{epoch}', commits=0)
    for subject in subjects:
        source.commit(message=subject, content=pi_message(subject), filename='m')
    return tree.add_repo(f'mylist/git/{epoch}.git', source=source)


@pytest.fixture
def inbox(tree: GrokTree) -> Path:
    """A public-inbox-shaped repository: <name>/git/<n>.git, with one message."""
    return add_epoch(tree, 0, ['First message'])


def deliver(tree: GrokTree, inbox: Path, subject: str) -> None:
    """Add one more message to the epoch and push it to the mirrored inbox."""
    source = tree.source(f'mylist-{inbox.stem}')
    source.commit(message=subject, content=pi_message(subject), filename='m')
    source.push(inbox)


def collecting_piper(tree: GrokTree, extra: str = '') -> tuple[Path, Path]:
    """A config whose pipe appends every message to a file; returns both."""
    outfile = tree.root / 'piped.txt'
    script = tree.root / 'pipe.sh'
    write_script(script, f'cat >> {outfile}\necho "---" >> {outfile}\n')
    cfgfile = write_piper_config(tree.root / 'pi-piper.conf', f'[DEFAULT]\npipe = {script}\n{extra}')
    return cfgfile, outfile


def piped_subjects(outfile: Path) -> list[str]:
    """The subjects that reached the pipe, in the order they arrived."""
    if not outfile.exists():
        return []
    return [line[len('Subject: ') :] for line in outfile.read_text().splitlines() if line.startswith('Subject: ')]


def tip(repo: Path) -> str:
    return git('rev-parse', 'master', cwd=repo).strip()


def tracked_at(repo: Path) -> str | None:
    statf = repo / 'pi-piper.latest'
    return statf.read_text().strip() if statf.exists() else None


def run_piper(tree: GrokTree, cfgfile: Path, repo: Path, *args: str, expect: int = 0) -> str:
    res = tree.run('grok-pi-piper', '-c', str(cfgfile), '-v', *args, str(repo), expect=expect)
    return res.stdout + res.stderr


@pytest.mark.parametrize(
    'config',
    [
        pytest.param('[DEFAULT]\n', id='no-pipe-at-all'),
        pytest.param('[DEFAULT]\npipe =\n', id='empty-pipe'),
        # grokmirror's own example config uses the literal string None to mean
        # "no piping", and pi-piper documents it that way.
        pytest.param('[DEFAULT]\npipe = None\n', id='pipe-is-None'),
    ],
)
def test_exits_promptly_without_a_pipe(tree: GrokTree, inbox: Path, config: str) -> None:
    # shlex.shlex(None) reads from *stdin*, so with no pipe configured the hook
    # blocked forever instead of exiting. run() has a timeout, so a return of
    # this bug fails the test rather than hanging the suite.
    cfgfile = write_piper_config(tree.root / 'pi-piper.conf', config)
    tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox), timeout=30)


def test_missing_config_file_is_reported(tree: GrokTree, inbox: Path) -> None:
    # The check was `if not cfgfile:` on an os.path.expanduser() result, which
    # -c being required already makes non-empty, so a config file that was not
    # there parsed as an empty one and the hook exited 0 having silently piped
    # nothing. Nobody watching a cron job would ever notice.
    res = tree.run('grok-pi-piper', '-c', str(tree.root / 'no-such.conf'), str(inbox), expect=1)

    assert 'does not exist' in res.stdout + res.stderr
    assert not (inbox / 'pi-piper.latest').exists()


def test_pipes_new_messages(tree: GrokTree, inbox: Path) -> None:
    # The pipe command gets each new message on stdin; collect them in a file so
    # the test can prove the hook actually ran.
    cfgfile, outfile = collecting_piper(tree)

    # First run only records where we are, since piping the entire history of a
    # list nobody has read yet is not what anyone wants.
    tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox))
    assert (inbox / 'pi-piper.latest').exists()
    assert not outfile.exists()

    # Now a new message arrives and gets piped.
    deliver(tree, inbox, 'Second message')
    tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox))

    piped = outfile.read_text()
    assert 'Subject: Second message' in piped
    assert piped.endswith('---\n')
    # Only the new message, not the whole history.
    assert 'First message' not in piped


def test_exotic_subject_characters_do_not_split_a_record(tree: GrokTree, inbox: Path) -> None:
    # These subjects are email Subject: headers, so they can hold anything a
    # mail client put there -- including \v, \f and U+0085, all of which
    # str.splitlines() treats as line breaks and git escapes in none of its
    # newline-delimited output. Records are NUL-terminated instead, so the
    # subject stays in one piece no matter what is in it.
    (inbox / 'pi-piper.latest').write_text(git('rev-parse', 'master', cwd=inbox).strip())
    subject = 'weird \v subject \x85 here \f end'
    deliver(tree, inbox, subject)

    revs = git_get_new_revs(str(inbox))

    assert revs == [(git('rev-parse', 'master', cwd=inbox).strip(), subject)]


def test_dry_run_changes_nothing(tree: GrokTree, inbox: Path) -> None:
    script = tree.root / 'pipe.sh'
    write_script(script, 'cat > /dev/null\n')
    cfgfile = write_piper_config(tree.root / 'pi-piper.conf', f'[DEFAULT]\npipe = {script}\n')

    tree.run('grok-pi-piper', '-c', str(cfgfile), '-d', str(inbox))

    assert not (inbox / 'pi-piper.latest').exists()
    assert not (tree.toplevel / 'mylist' / 'pi-piper.setup-epoch').exists()


def test_unexecutable_pipe_is_reported(tree: GrokTree, inbox: Path) -> None:
    # The check used os.EX_OK, which is 0 -- the same value as os.F_OK -- so it
    # only tested that the file exists. A pipe command without the execute bit
    # got as far as being run, and failed with a confusing error instead.
    script = tree.root / 'pipe.sh'
    write_script(script, 'true\n', executable=False)
    cfgfile = write_piper_config(tree.root / 'pi-piper.conf', f'[DEFAULT]\npipe = {script}\n')

    res = tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox), expect=1)
    assert 'Cannot execute' in res.stdout + res.stderr


def test_missing_pipe_command_is_reported(tree: GrokTree, inbox: Path) -> None:
    cfgfile = write_piper_config(tree.root / 'pi-piper.conf', f'[DEFAULT]\npipe = {tree.root}/no-such-command\n')

    res = tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox), expect=1)
    assert 'Cannot execute' in res.stdout + res.stderr


def test_per_list_section_wins_over_default(tree: GrokTree, inbox: Path) -> None:
    # Sections are matched against */<name>/git/*.git, which is how one config
    # file can pipe different lists to different commands.
    outfile = tree.root / 'piped.txt'
    script = tree.root / 'pipe.sh'
    write_script(script, f'cat >> {outfile}\n')
    cfgfile = write_piper_config(
        tree.root / 'pi-piper.conf',
        f'[DEFAULT]\npipe = None\n\n[mylist]\npipe = {script}\n',
    )

    tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox))
    assert (inbox / 'pi-piper.latest').exists()

    deliver(tree, inbox, 'Second message')
    tree.run('grok-pi-piper', '-c', str(cfgfile), str(inbox))

    assert 'Subject: Second message' in outfile.read_text()


@pytest.mark.parametrize('rollover', [False, True], ids=['first-epoch', 'rollover'])
def test_repo_with_no_master_is_skipped(tree: GrokTree, rollover: bool) -> None:
    """An epoch that has no master yet is skipped quietly, and tried again later.

    grok-pull creates the bare repository before it fetches into it, so the
    hook can meet an epoch with no master, both on a first-time setup and on
    a rollover. Nothing can be tracked or piped yet, and a traceback from an
    unattended hook helps nobody.
    """
    if rollover:
        cfgfile, _outfile = collecting_piper(tree)
        run_piper(tree, cfgfile, add_epoch(tree, 0, ['First message']))
        inbox = tree.add_empty_repo('mylist/git/1.git')
    else:
        inbox = tree.add_empty_repo('mylist/git/0.git')
        script = tree.root / 'pipe.sh'
        write_script(script, 'cat > /dev/null\n')
        cfgfile = write_piper_config(tree.root / 'pi-piper.conf', f'[DEFAULT]\npipe = {script}\n')

    output = run_piper(tree, cfgfile, inbox)

    assert not (inbox / 'pi-piper.latest').exists()
    assert 'Could not list revs' in output


@pytest.mark.parametrize('set_up_by', ['piper', 'older-piper', 'damaged-marker'])
def test_rollover_pipes_new_epoch_from_root(tree: GrokTree, inbox: Path, set_up_by: str) -> None:
    """A new epoch of a tracked inbox is new mail, all of it, from its first commit.

    public-inbox starts a new epoch with the message that did not fit in the
    old one, and more can arrive before the replica first pulls it. Starting
    the new epoch at its tip, like a first-time setup does, would drop all of
    them without a word. An inbox set up by an older grok-pi-piper has
    bookmarks in its epochs but nothing at the inbox level, and its first
    rollover must work too, as must one whose inbox-level record got
    damaged.
    """
    cfgfile, outfile = collecting_piper(tree)
    if set_up_by == 'older-piper':
        (inbox / 'pi-piper.latest').write_text(tip(inbox))
    else:
        run_piper(tree, cfgfile, inbox)
    if set_up_by == 'damaged-marker':
        (tree.toplevel / 'mylist' / 'pi-piper.setup-epoch').write_text('garbage\n')

    epoch1 = add_epoch(tree, 1, ['One', 'Two', 'Three'])
    run_piper(tree, cfgfile, epoch1)

    assert piped_subjects(outfile) == ['One', 'Two', 'Three']
    assert tracked_at(epoch1) == tip(epoch1)


@pytest.mark.parametrize('order', [(0, 1, 2), (2, 0, 1)], ids=['ascending', 'shuffled'])
def test_first_setup_of_many_epochs_pipes_nothing(tree: GrokTree, order: tuple[int, ...]) -> None:
    """A first-time clone of an inbox with history pipes none of it, whatever the hook order.

    grok-pull clones all epochs in one run and their hooks finish in any
    order. An epoch that sees a sibling tracked a moment ago must not take
    itself for a rollover, or the consumer gets years of old mail. The
    epoch that does come later still has to be piped in full.
    """
    cfgfile, outfile = collecting_piper(tree)
    epochs = [add_epoch(tree, n, [f'Old {n}a', f'Old {n}b']) for n in range(3)]

    for n in order:
        run_piper(tree, cfgfile, epochs[n])

    assert piped_subjects(outfile) == []
    assert [tracked_at(epoch) for epoch in epochs] == [tip(epoch) for epoch in epochs]

    epoch3 = add_epoch(tree, 3, ['New a', 'New b'])
    run_piper(tree, cfgfile, epoch3)

    assert piped_subjects(outfile) == ['New a', 'New b']
    assert tracked_at(epoch3) == tip(epoch3)


def test_late_older_epoch_is_not_a_rollover(tree: GrokTree) -> None:
    """An epoch below the newest one at setup time starts at its tip, even if it arrives late.

    A clone of an old epoch can fail and succeed on a later run, after its
    siblings are tracked. public-inbox never writes to an old epoch again,
    so all of its mail is old mail.
    """
    cfgfile, outfile = collecting_piper(tree)
    epoch0 = add_epoch(tree, 0, ['Old 0'])
    tree.add_empty_repo('mylist/git/1.git')
    epoch2 = add_epoch(tree, 2, ['Old 2'])
    run_piper(tree, cfgfile, epoch0)
    run_piper(tree, cfgfile, epoch2)

    source = tree.source('mylist-1', commits=0)
    source.commit(message='Old 1', content=pi_message('Old 1'), filename='m')
    epoch1 = tree.path('mylist/git/1.git')
    source.push(epoch1)
    run_piper(tree, cfgfile, epoch1)

    assert piped_subjects(outfile) == []
    assert tracked_at(epoch1) == tip(epoch1)


def test_shallow_rollover_reshallows_at_last_piped(tree: GrokTree, inbox: Path) -> None:
    """With shallow = yes, a piped rollover epoch is cut back to its last piped message.

    Shallow mode exists to keep large archives small, and a new epoch grows
    into the largest repository of the inbox, so it must be pruned like any
    other once its messages are piped.
    """
    cfgfile, outfile = collecting_piper(tree, extra='shallow = yes\n')
    run_piper(tree, cfgfile, inbox)

    epoch1 = add_epoch(tree, 1, ['One', 'Two', 'Three'])
    run_piper(tree, cfgfile, epoch1)

    assert piped_subjects(outfile) == ['One', 'Two', 'Three']
    assert (epoch1 / 'shallow').read_text().strip() == tip(epoch1)
    assert git('rev-list', '--count', 'master', cwd=epoch1).strip() == '1'


def test_failed_rollover_is_retried_from_root(tree: GrokTree, inbox: Path) -> None:
    """A rollover whose very first message fails to pipe is piped from the root next time.

    Nothing was delivered, so nothing may be marked as delivered: the next
    run has to treat the epoch as a rollover again, not as a fresh inbox.
    """
    cfgfile, outfile = collecting_piper(tree)
    run_piper(tree, cfgfile, inbox)
    script = tree.root / 'pipe.sh'
    good_pipe = script.read_text()
    write_script(script, 'cat > /dev/null\nexit 1\n')

    epoch1 = add_epoch(tree, 1, ['One', 'Two'])
    run_piper(tree, cfgfile, epoch1, expect=1)
    assert tracked_at(epoch1) is None

    script.write_text(good_pipe)
    run_piper(tree, cfgfile, epoch1)

    assert piped_subjects(outfile) == ['One', 'Two']
    assert tracked_at(epoch1) == tip(epoch1)


def test_dry_run_rollover_changes_nothing(tree: GrokTree, inbox: Path) -> None:
    """A dry run on a rollover lists what it would pipe and leaves no trace.

    This is how an admin checks what a rollover would send before letting
    it go to a consumer like patchwork.
    """
    cfgfile, outfile = collecting_piper(tree)
    run_piper(tree, cfgfile, inbox)

    epoch1 = add_epoch(tree, 1, ['One', 'Two'])
    output = run_piper(tree, cfgfile, epoch1, '-d')

    assert output.count('[DRYRUN]') == 2
    assert piped_subjects(outfile) == []
    assert tracked_at(epoch1) is None
