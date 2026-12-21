===========
Maintenance
===========

Git repositories need routine repacking and integrity checks, whether they
are mirrored or not. ``grok-fsck`` does both, and it is also what sets up
object storage, so it is not optional on a replica.

Running grok-fsck
=================

.. code-block:: bash

   grok-fsck -c /etc/grokmirror/grokmirror.conf

A normal run checks only the repositories that are due, based on
``fsck.frequency``. Each repository is scheduled at a random offset within
the first cycle, so the load spreads out instead of landing on one night.

Run it once a day. It will usually find little or nothing to do, which is
the point: the day it does have work, it is only a fraction of the tree.

The systemd timer in ``contrib/`` does exactly this:

.. code-block:: bash

   sudo cp contrib/grok-fsck@.service contrib/grok-fsck@.timer /etc/systemd/system/
   sudo systemctl enable --now grok-fsck@grokmirror.timer

Or from cron:

.. code-block:: bash

   0 2 * * * /usr/bin/grok-fsck -c /etc/grokmirror/grokmirror.conf

Useful modes
------------

``-f``, ``--force``
    Check every repository right now, ignoring the schedule. Use this
    after the initial clone of a replica to get object storage set up in
    one pass instead of waiting out a full cycle.

``--repack-only``
    Repack what needs repacking and skip the integrity checks. Cheap
    enough for a nightly run alongside the regular schedule.

``--connectivity``
    Run ``git fsck`` on everything, but check connectivity only. Much
    faster than a full fsck across the whole tree.

``--repack-all-quick``, ``--repack-all-full``
    Repack everything, either quickly or thoroughly. A quick repack is
    geometric (with git 2.41 or newer): it only rolls up the small packs
    and never rewrites or drops the bulk of a repository. A full repack
    consolidates everything into a single pack (plus a cruft pack holding
    the unreachable objects), which on a large tree is expensive -- reach
    for it after a bulk import, not routinely.

Leftover .keep files
--------------------

While ``git fetch`` receives a pack, it protects the pack with a
``.keep`` file, and removes that file when the fetch is done. A fetch
that is killed (out of memory, a power loss) leaves the file behind.
Git never repacks a kept pack, so such a pack is never rolled up, and
after a full repack its objects are on disk twice. On the origin server,
a push that is killed leaves the same kind of file.

Before every repack, grok-fsck removes a ``.keep`` file when all of this
is true:

* its text is what git writes: ``fetch-pack <pid> on <host>`` for a
  fetch, ``receive-pack <pid> on <host>`` for a push;
* the host is this machine;
* no process with that pid is running;
* the file is more than a day old.

The age is a second proof that the fetch or the push is over. A process
in a container can have the hostname of this machine and a pid that
grok-fsck cannot see.

Only the ``.keep`` goes; the repack then treats the pack like any other.
Every other ``.keep`` file stays. To keep a pack on purpose, an empty
``.keep`` made with ``touch`` is enough, and so is one with any text of
your own.

Object Storage
==============

Object storage is set up by grok-fsck, not by grok-pull. If your mirror
takes far more disk than the origin does, this is why: run ``grok-fsck
-f`` once and the forks will collapse into a shared object pool.

Grok-fsck finds related repositories by comparing root commits. When it
finds two or more, it creates an objstore repository under
``core.objstore``, fetches every ref from each sibling into
``refs/virtual/<hash>/``, points the siblings at it through
``objects/info/alternates``, and repacks them down to metadata.

Repositories that leave a fork group -- because they were repacked
standalone and their alternates removed -- are left alone and reported in
the log. Nothing is silently undone.

Three knobs are worth setting on a large tree:

* ``fsck.baselines`` cuts down ref negotiation when many forks share an
  objstore.
* ``fsck.islandcores`` gives the most-cloned repository priority when
  delta islands are built.
* ``fsck.tip_packs`` makes shallow clones of the listed repositories
  cheap. See below.

See :doc:`configuration`.

Tip Packs
---------

A shallow clone (``git clone --depth 1``) cannot use bitmaps, and git can
only send a stored delta as it is when the client also gets the delta's
base. A shallow clone gets almost none of the bases, so git compresses
most of the tree again, for every single clone. For linux.git that is
about a minute of CPU each time.

A tip pack fixes this. It is an extra pack in the objstore repository
that holds exactly the objects of one commit, with deltas only against
each other. Grok-fsck writes the objstore's multi-pack-index so that it
prefers the tip pack, and git then sends those objects as they are. A
shallow clone of linux.git takes 2 to 3 CPU-seconds instead of about 60,
even when the tip pack is a week old.

What grok-fsck does for a tip pack:

* It builds the pack from the objstore's copy of the ref, and gives it a
  ``.keep`` file, so that geometric repacks leave it alone.
* Repositories (or refs) that share an objstore repository share one tip
  pack. Each tip in it gets a delta island of its own, so an object of
  one tree is never stored as a delta against an object of another tree.
  A shallow clone of any one of them is then as cheap as with a tip pack
  of its own, but the pack takes more space: on linux.git, three tips
  took 568 MB, where one takes 300 MB.
* It builds a new one when the ref has moved and the current one is older
  than ``fsck.tip_pack_refresh`` days. The old tip pack only loses its
  ``.keep``; the next repack absorbs it. Grok-fsck never deletes it,
  because it may hold the only copy of some objects.
* It writes the multi-pack-index itself, without a bitmap. A bitmap in the
  multi-pack-index would have to prefer the tip pack too, and that makes
  full clones several times more expensive. The bitmap stays on the big
  pack instead, which only full repacks rewrite. When no pack has a
  bitmap, grok-fsck does a full repack of the objstore repository on its
  next run, whatever the schedule says. This happens on the first run
  after you set ``tip_packs`` for a repository, so expect that run to
  take longer.

Tip packs need git 2.41 or newer.

.. warning::
   Siblings sharing an object pool means an object pushed to one of them
   can be fetched through any other one by hash, exactly as GitHub forks
   behave. List anything sensitive in ``core.private``.

Error Reports and Recloning
===========================

When a run finds errors, grok-fsck mails a report to ``fsck.report_to``
(``root`` by default). A clean run mails nothing.

Not everything git reports is worth waking up for. ``fsck.ignore_errors``
holds substrings to treat as benign, and its default covers the usual
harmless notices.

Some things grok-fsck simply fixes. A commit-graph that still lists
commits the repository no longer has -- they became unreachable and were
pruned -- makes ``git fsck`` complain about every one of them. That is
not damage, so the graph is thrown away and rewritten, and nothing is
reported.

Others it can only explain. ``refs/heads/foo: invalid sha1 pointer
000...0`` is how git reports a ref that does not resolve, and the usual
cause is a symbolic ref whose target has since been deleted. Git
considers that legal -- an unborn branch looks the same -- so the report
names the symref and the target it cannot find, and leaves the ref alone:
cleaning it up is a decision for whoever runs the repository.

At the other end, ``fsck.reclone_on_errors`` lists substrings that mean
the repository is damaged past local repair -- a missing tree, a broken
link. When one matches, grok-fsck marks the repository for recloning and
the next ``grok-pull`` run fetches a fresh copy.

This only works on a replica. A repository with no mirror remote has
nowhere to reclone from and no grok-pull run to do it, so grok-fsck
reports it as needing manual attention and leaves it alone.

Repositories That Stop Replicating
==================================

Every ``grok-fsck`` run fingerprints every repository and compares the result
with the manifest, because the fingerprint is the whole of grokmirror's
"does this need updating?" logic. A repository that disagrees with its
manifest entry is a repository that is not being replicated, and nothing
else in grokmirror ever notices.

Two things show up this way, and both go into the report.

``Repositories that git cannot fingerprint`` means ``git show-ref`` failed,
usually because a ref file is damaged. Nothing can fingerprint such a
repository, so ``grok-manifest`` skips it and leaves its manifest entry
frozen at whatever it last said -- pushes keep landing on the origin, and no
replica ever hears about them. This is silent otherwise: the only message
``grok-manifest`` produces goes to whoever ran ``git push``.

``Repositories that do not match the manifest`` means the refs list fine and
simply disagree. On an origin that points at ``grok-manifest`` not running
or not finishing; on a replica, at ``grok-pull`` not getting through. A
replica is legitimately behind for a few minutes after a push, so a
mismatch is only reported if it is still there on the next run.

If that second list covers most of the tree, the fingerprints are being
calculated differently on the two ends: set ``manifest.ignore_refs`` to
match the origin. Every command that fingerprints reads that setting, so
until it matches, ``grok-pull`` also refetches each of those repositories
on every run without anything ever changing.

Log Rotation
============

Grokmirror never rotates its own log, and ``loglevel = debug`` produces a
great deal of it. Install the example from ``contrib/logrotate``.

Hooks
=====

The ``[pull]`` hooks are how grokmirror drives other work off replication.
Each can hold several commands, one per line.

``post_update_hook`` fires after every repository that changed, receiving
its path. ``post_clone_complete_hook`` fires once a batch of new clones
finishes, with their paths on stdin. ``post_work_complete_hook`` fires
when the queue drains.

The three-stage arrangement matters for anything that has an expensive
"finish the job" step. Indexing a public-inbox mirror is the canonical
example:

.. code-block:: ini

   [pull]
   post_clone_complete_hook = /usr/bin/grok-pi-indexer -c /etc/public-inbox/config -j 4 --no-fsync init
   post_update_hook = /usr/bin/grok-pi-indexer -c /etc/public-inbox/config update
   post_work_complete_hook = /usr/bin/grok-pi-indexer -c /etc/public-inbox/config -j 4 --no-fsync extindex

New archives get initialized once when they finish cloning, each update
gets indexed as it lands, and the expensive cross-archive index is rebuilt
only after everything has settled.

Hooks are not run under a timeout, on purpose: indexing a large archive
can legitimately take days. Remote git operations are, at a generous six
hours, so a worker stuck on a dead connection eventually recovers.

Other Tools
===========

``grok-dumb-pull``
    Updates repositories that grokmirror does not manage -- ones you clone
    from somewhere without a manifest. It is a plain "fetch these
    remotes" tool with grokmirror's locking, so it can share a tree with
    the managed repositories safely.

``grok-bundle``
    Generates ``clone.bundle`` files in the layout Android's ``repo`` tool
    expects, so that clones can be offloaded to a CDN.

``grok-shallow-tar``
    Publishes shallow, single-branch clones as tarballs, so a CI system
    can fetch one off a CDN instead of making the server build the same
    ``--depth=1`` pack for every job it runs.

``grok-pi-piper``
    Pipes new messages from mirrored public-inbox archives into a command,
    such as procmail. It can also configure the archives as shallow and
    prune messages it has already delivered, which saves a lot of disk.
    The first run on an inbox pipes nothing, so you do not get its old
    mail. A new epoch that the inbox starts after that is piped from its
    first message. Configured separately in ``pi-piper.conf``.

``grok-pi-indexer``
    Runs public-inbox's indexing commands over mirrored archives. Designed
    to be called from the ``[pull]`` hooks, as shown earlier.

Each has a man page with the full set of options.

Consuming a shallow tarball
===========================

The consuming side is worth spelling out, because a tarball arrives over
the network with none of the checks git normally applies to a clone. A job
that wants a specific commit does:

.. code-block:: bash

   curl -sSfL https://cdn.example.org/shallow/pub/scm/linux/kernel/git/stable/linux.linux-6.18.y.shallow.latest.tar | tar -x
   cd linux
   rm -rf .git/hooks .git/config .git/objects/info/alternates
   git init -q
   git remote add -t linux-6.18.y --no-tags origin \
       https://git.kernel.org/pub/scm/linux/kernel/git/stable/linux.git
   git fsck
   git fetch --depth=1 origin "$WANTED_SHA"
   git checkout "$WANTED_SHA"

Throwing away ``.git/config`` is the load-bearing step, and it is not the
same as clearing the hooks. git reads that file as instructions rather than
as data: ``core.hooksPath`` relocates the hooks the job just deleted,
``core.fsmonitor`` names a program run during ordinary commands -- including
during the ``git fsck`` meant to check the tree -- and ``core.sshCommand``
and ``remote.*.uploadpack`` run one on a fetch. ``git init`` writes a clean
config back while keeping the objects, the refs and the shallow boundary,
so re-adding the remote with the branch and ``--no-tags`` is all it costs.

Give ``git remote add`` a URL your own configuration knows. The origin
baked into the tarball is a convenience, not a thing to trust -- it came in
the archive along with everything else.

The fsck proves every object is intact and is what its name says it is,
which takes about ten seconds on a kernel-sized tree. It does not prove the
history is genuine; a fabricated commit is a perfectly valid object. That
part comes from naming the commit by its full object ID from a source you
trust, which is what ``$WANTED_SHA`` is above. An object ID is checked
against the object it names, while a branch or tag inside the tarball is
only whatever the tarball says it is.

Never drop the ``--depth=1``, and never run ``git remote update`` in an
unpacked tarball -- that command takes no ``--depth``, so there is no safe
way to use it here.

``.git/shallow`` records *where* the history was cut, not *how deep* it is.
It is a list of boundary commits; a later fetch stops walking at exactly
those commits and nowhere else, and nothing reapplies the depth the clone
was made with. On a linear branch the difference never shows. On a
merge-heavy branch it is ruinous, because every merged side branch forks
below the boundary commit and so is never cut off. One ordinary fast-forward
``git remote update`` on torvalds/linux.git was measured pulling a 2.6 GiB
pack, after the server enumerated all 11.8 million objects to build it.

``--depth=1`` takes either a branch name, which moves the tree to that
branch's current tip, or a full object ID as above, which is how a job
reaches a commit part-way between the tarball's tip and the branch head.
The object-ID form needs ``uploadpack.allowReachableSHA1InWant`` enabled on
the server.

Do not run ``git fetch --unshallow`` on an unpacked tarball either. It asks
the server to build the entire history as a single pack, which is heavier
than the shallow clones these tarballs exist to replace. A job that
genuinely needs full history should clone the repository normally.
