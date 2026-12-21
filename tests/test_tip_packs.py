# SPDX-License-Identifier: GPL-3.0-or-later
"""Tip packs: cheap shallow clones of big objstore children.

A shallow clone cannot use bitmaps, and pack-objects can only reuse a stored
delta when its base is sent too. Most bases of a tip tree are not, so a
shallow clone of linux.git recompresses most of the tree on every request.
A "tip pack" in the objstore repo holds exactly the objects of a chosen tip,
with deltas against each other, and the objstore's multi-pack-index prefers
it, so pack-objects finds every tip object there and reuses it as it is.

What these tests pin down, because each one was measured to matter:

* the midx must prefer the tip pack, or the tip pack does nothing;
* the midx must not carry a bitmap, because a midx bitmap that prefers the
  tip pack makes full clones several times more expensive; the bitmap lives
  on the big pack instead, written by full repacks;
* grok-fsck never deletes a tip pack; it only takes away the .keep and
  leaves the pack for git repack to absorb. A geometric repack leaves out of
  the pack it writes every object a kept pack already has, so a tip pack can
  hold the only copy of an object, and deleting it would lose that object.
"""

from __future__ import annotations

import random
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest

import grokmirror
import grokmirror.fsck

from support import GrokTree, assert_clean, git, midx_object_packs, repacked

pytestmark = pytest.mark.slow


def pack_dir(repo: Path) -> Path:
    return repo / 'objects' / 'pack'


def kept_packs(repo: Path) -> list[str]:
    return sorted(p.with_suffix('.pack').name for p in pack_dir(repo).glob('pack-*.keep'))


def pack_objects(repo: Path, pack: str) -> set[str]:
    idx = (pack_dir(repo) / pack).with_suffix('.idx')
    out = subprocess.run(['git', 'show-index'], stdin=idx.open('rb'), capture_output=True, text=True, check=True)
    return {line.split()[1] for line in out.stdout.splitlines()}


def tip_objects(repo: Path, rev: str = 'HEAD') -> set[str]:
    out = git('rev-list', '--objects', '--no-walk', rev, cwd=repo)
    return {line.split()[0] for line in out.splitlines()}


def midx_bitmaps(repo: Path) -> list[Path]:
    return list(pack_dir(repo).glob('multi-pack-index*.bitmap'))


def tip_group(tree: GrokTree, fsck: dict[str, str] | None = None) -> tuple[Path, Path, Path]:
    """Two forks in one objstore repo, with a tip pack configured for 'one'."""
    # Some history, so that the tip pack is not simply the whole repository
    # under the same pack name.
    tree.source(commits=5)
    one = tree.add_repo('test/one.git')
    fork = tree.add_repo('test/fork.git')
    tree.run_manifest()
    tree.write_config({'fsck': {'tip_packs': '/test/one.git', **(fsck or {})}})
    # The first run migrates the pair into a new objstore repo, which always
    # gets a full repack straight away, and the tip pack along with it.
    repacked(tree, '-f')
    (obstrepo,) = tree.objstore_repos()
    return one, fork, obstrepo


def advance(tree: GrokTree, repo: Path, big: bool = False) -> str:
    """Push a new commit to repo the way grok-pull would deliver it.

    A big commit (an incompressible megabyte) is what it takes to get an
    objstore repo queued for a repack at all; see test_fork_group_repack.
    """
    src = tree.source()
    content = random.Random(src.commits).randbytes(1500000).hex() if big else None
    head = src.commit(content=content)
    src.push(repo)
    # The objstore fetch is fingerprint-gated, and refreshing the fingerprint
    # is grok-pull's job.
    grokmirror.set_repo_fingerprint(str(tree.toplevel), '/' + str(repo.relative_to(tree.toplevel)))
    return head


def assert_tip_pack_serves(obstrepo: Path, child: Path, rev: str = 'HEAD') -> str:
    """Assert there is one tip pack, it holds child's tip, and the midx prefers it."""
    (tip,) = kept_packs(obstrepo)
    wanted = tip_objects(child, rev)
    assert pack_objects(obstrepo, tip) == wanted
    choices = midx_object_packs(obstrepo)
    assert {choices[oid] for oid in wanted} == {tip}
    return tip


def test_tip_pack_holds_the_tip_and_the_midx_prefers_it(tree: GrokTree, tmp_path: Path) -> None:
    one, fork, obstrepo = tip_group(tree)

    assert_tip_pack_serves(obstrepo, one)
    # The bitmap is on the big pack, where full clones need it, and not in
    # the midx, where it would have to prefer the tip pack too.
    assert midx_bitmaps(obstrepo) == []
    assert list(pack_dir(obstrepo).glob('pack-*.bitmap'))
    assert_clean(one, fork, obstrepo)

    # And it serves a real shallow clone through the child's alternates.
    clone = tmp_path / 'shallow'
    git('clone', '-q', '--bare', '--depth', '1', f'file://{one}', str(clone))
    assert git('rev-parse', 'HEAD', cwd=clone) == git('rev-parse', 'HEAD', cwd=one)


def test_quick_repack_leaves_the_tip_pack_preferred(tree: GrokTree) -> None:
    # Within tip_pack_refresh (a day by default) a moved ref does not get a
    # new tip pack: a tip pack a few days old still saves almost everything,
    # and building one costs about as much as one shallow clone.
    one, fork, obstrepo = tip_group(tree)
    (before,) = kept_packs(obstrepo)
    oldhead = git('rev-parse', 'HEAD', cwd=one).strip()
    advance(tree, one, big=True)

    flags = repacked(tree, '--repack-all-quick')

    # No --write-midx: git would write one that prefers the largest pack,
    # and grok-fsck writes its own anyway. No bitmap either, because a
    # geometric repack can only ever put one into the midx.
    assert flags[str(obstrepo)] == '--geometric=2 --no-write-bitmap-index -d'
    assert kept_packs(obstrepo) == [before]
    assert_tip_pack_serves(obstrepo, one, oldhead)
    assert midx_bitmaps(obstrepo) == []
    assert_clean(one, fork, obstrepo)


def test_moved_ref_gets_a_new_tip_pack_and_git_absorbs_the_old_one(tree: GrokTree) -> None:
    one, fork, obstrepo = tip_group(tree, {'tip_pack_refresh': '0'})
    (old,) = kept_packs(obstrepo)
    oldhead = git('rev-parse', 'HEAD', cwd=one).strip()
    advance(tree, one)

    # Nothing here is big enough to need a repack: the tip pack alone is
    # enough reason for grok-fsck to visit the objstore repo.
    tree.run_fsck()

    new = assert_tip_pack_serves(obstrepo, one)
    assert new != old
    # The old one is an ordinary pack now, still on disk.
    assert (pack_dir(obstrepo) / old).exists()
    only_old = tip_objects(one, oldhead) - tip_objects(one)
    assert only_old

    # Geometric repacks skip whatever the kept tip pack holds, and the old
    # pack gets rolled up or absorbed by git along the way: nothing may go
    # missing through any of it.
    advance(tree, one, big=True)
    tree.run_fsck('--repack-all-quick')
    assert_clean(one, fork, obstrepo)
    advance(tree, one, big=True)
    tree.run_fsck('--repack-all-full')

    assert not (pack_dir(obstrepo) / old).exists()
    assert_tip_pack_serves(obstrepo, one)
    assert_clean(one, fork, obstrepo)
    for oid in only_old:
        git('cat-file', '-e', oid, cwd=one)


@pytest.mark.parametrize('option', ['extra_repack_flags', 'extra_repack_flags_full'])
def test_configured_write_midx_does_not_cost_the_pack_bitmap(tree: GrokTree, option: str) -> None:
    # With -m (--write-midx), git puts the bitmap on the midx instead of the
    # big pack. That midx is replaced by one without a bitmap, so none would
    # be left, and every later run would do another full repack to get it.
    one, fork, obstrepo = tip_group(tree, {option: '-m'})

    assert list(pack_dir(obstrepo).glob('pack-*.bitmap'))
    assert midx_bitmaps(obstrepo) == []
    assert_tip_pack_serves(obstrepo, one)
    assert str(obstrepo) not in repacked(tree, '--repack-only')
    assert_clean(one, fork, obstrepo)


def test_no_tip_pack_before_the_big_pack_has_a_bitmap(tree: GrokTree) -> None:
    # A tip pack takes the bitmap out of the midx, so the big pack must have
    # one of its own first, or full clones get no bitmap at all. That is the
    # state of every objstore repo on the day tip_packs is first set for it
    # (geometric repacks only keep a midx bitmap), and of one whose big pack
    # a geometric repack has rolled up. Only a full repack writes a pack
    # bitmap, so grok-fsck must do one in that same run.
    tree.source(commits=5)
    one = tree.add_repo('test/one.git')
    fork = tree.add_repo('test/fork.git')
    tree.run_manifest()
    tree.write_config()
    tree.run_fsck('-f')
    (obstrepo,) = tree.objstore_repos()
    for bitmap in pack_dir(obstrepo).glob('pack-*.bitmap'):
        bitmap.unlink()
    tree.write_config({'fsck': {'tip_packs': '/test/one.git'}})

    flags = repacked(tree)

    assert flags[str(obstrepo)].startswith('-a ')
    assert list(pack_dir(obstrepo).glob('pack-*.bitmap'))
    assert midx_bitmaps(obstrepo) == []
    assert_tip_pack_serves(obstrepo, one)
    assert not (obstrepo / 'grokmirror.repack').exists()
    assert_clean(one, fork, obstrepo)


@pytest.mark.parametrize('still_configured', [True, False])
def test_tip_pack_that_the_state_file_forgot_is_retired(tree: GrokTree, still_configured: bool) -> None:
    # The state file can be lost or damaged, or a run can die between writing
    # a .keep and saving the state. A kept pack that nothing remembers would
    # stay kept forever: hundreds of megabytes on linux.git, whose objects
    # every later geometric repack leaves out of the packs it writes. So the
    # .keep files themselves say which packs are tip packs.
    one, fork, obstrepo = tip_group(tree, {'tip_pack_refresh': '0'})
    (old,) = kept_packs(obstrepo)
    (obstrepo / 'grokmirror.tippack').unlink()
    if still_configured:
        advance(tree, one)
    else:
        tree.write_config()

    tree.run_fsck()

    if still_configured:
        assert assert_tip_pack_serves(obstrepo, one) != old
    else:
        assert kept_packs(obstrepo) == []
    assert (pack_dir(obstrepo) / old).exists()
    assert_clean(one, fork, obstrepo)


def test_tip_pack_without_islands_is_not_kept(tree: GrokTree, monkeypatch: pytest.MonkeyPatch) -> None:
    # The islands come from the refs of the throwaway repository. Without
    # them pack-objects still writes a pack, but one with deltas across
    # trees, which makes every shallow clone many times more expensive than
    # the tip pack it would replace. Better no new tip pack than that one.
    tree.source(commits=2)
    repo = tree.add_repo('test/one.git')
    head = git('rev-parse', 'HEAD', cwd=repo).strip()
    real = grokmirror.run_git_command

    def no_refs(
        fullpath: grokmirror.StrPath | None,
        args: list[str],
        stdin: bytes | None = None,
        env: dict[str, str] | None = None,
    ) -> tuple[int, str, str]:
        if args[0] == 'update-ref':
            return 1, '', 'fatal: cannot lock ref'
        return real(fullpath, args, stdin, env=env)

    monkeypatch.setattr(grokmirror, 'run_git_command', no_refs)

    assert grokmirror.fsck.build_tip_pack(str(repo), [head]) is None
    assert kept_packs(repo) == []


def test_tip_pack_is_built_where_the_pack_goes(tree: GrokTree, monkeypatch: pytest.MonkeyPatch) -> None:
    # pack-objects writes the pack next to the objects of the repository it
    # runs in, and then renames it into the objstore repo. From a temp dir on
    # another filesystem (a tmpfs /tmp) that rename fails; on the same one
    # the pack keeps the temp dir's SELinux label, which the web server may
    # not read, so every clone through the objstore fails. Only the first
    # can be set up in a test, and it proves the same thing.
    shm = Path('/dev/shm')
    if not shm.is_dir() or shm.stat().st_dev == tree.toplevel.stat().st_dev:
        pytest.skip('needs a temp dir on another filesystem than the test tree')
    tree.source(commits=2)
    repo = tree.add_repo('test/one.git')
    head = git('rev-parse', 'HEAD', cwd=repo).strip()
    tmpdir = tempfile.mkdtemp(prefix='grok-test-', dir=shm)
    monkeypatch.setattr(tempfile, 'tempdir', tmpdir)
    try:
        pack = grokmirror.fsck.build_tip_pack(str(repo), [head])
        leftovers = list(Path(tmpdir).iterdir())
    finally:
        shutil.rmtree(tmpdir)

    assert pack is not None
    assert kept_packs(repo) == [pack]
    assert pack_objects(repo, pack) == tip_objects(repo)
    assert leftovers == []


def test_shared_tip_pack_keeps_each_tip_self_contained(tree: GrokTree) -> None:
    # Several refs share one tip pack, and a shallow clone of one of them only
    # gets that one tree. Any object stored as a delta against an object from
    # another tree has to be recompressed for that clone: on linux.git a pack
    # for three refs got 10-20 times more expensive that way. So every delta
    # in the tip pack must have a base that every tip holding the object holds
    # too -- which is what delta islands enforce, one island per ref.
    src = tree.source('islands', commits=0)
    text = ''.join(f'line {i} of a file that is long enough to be worth a delta\n' for i in range(2000))
    src.commit(content=text)
    src.tag('old')
    src.commit(content=text.replace('line 1000 ', 'line one thousand '))
    # A near copy inside the newer tree, so there is a delta that is allowed.
    src.commit(content=text.replace('line 1500 ', 'line fifteen hundred '), filename='copy.txt')
    one = tree.add_repo('test/one.git', source=src)
    src.push(one, 'refs/tags/old:refs/tags/old')
    fork = tree.add_repo('test/fork.git', source=src)
    tree.run_manifest()
    tree.write_config({'fsck': {'tip_packs': '/test/one.git\n/test/one.git:refs/tags/old'}})
    repacked(tree, '-f')
    (obstrepo,) = tree.objstore_repos()

    (tip,) = kept_packs(obstrepo)
    tips = {rev: tip_objects(one, rev) for rev in ('HEAD', 'old')}
    assert pack_objects(obstrepo, tip) == tips['HEAD'] | tips['old']
    # verify-pack -v prints a delta's base as the seventh column.
    out = git('verify-pack', '-v', str((pack_dir(obstrepo) / tip).with_suffix('.idx')))
    bases = {cols[0]: cols[6] for cols in (line.split() for line in out.splitlines()) if len(cols) == 7}
    assert bases, 'no deltas at all, so this proves nothing'
    for oid, base in bases.items():
        held_by = {rev for rev, objs in tips.items() if oid in objs}
        assert held_by <= {rev for rev, objs in tips.items() if base in objs}
    assert_clean(one, fork, obstrepo)


def test_disabling_tip_packs_retires_the_tip_pack(tree: GrokTree) -> None:
    one, fork, obstrepo = tip_group(tree)
    (old,) = kept_packs(obstrepo)
    tree.write_config()

    tree.run_fsck()

    assert kept_packs(obstrepo) == []
    assert not (obstrepo / 'grokmirror.tippack').exists()
    # With the tip pack gone, the objstore repo is back to the usual flags.
    # The old tip pack is an ordinary pack to git now, whether or not this
    # geometric repack happens to roll it up.
    advance(tree, one, big=True)
    flags = repacked(tree, '--repack-all-quick')
    assert flags[str(obstrepo)] == '--geometric=2 --write-midx -d'
    assert not (pack_dir(obstrepo) / old).with_suffix('.keep').exists()
    assert_clean(one, fork, obstrepo)
