# restic for the backups, with the local backend syncing the directories it
# creates. restic syncs a file and then its directory after renaming it into
# place, but not the parent of a directory it has just made (a new
# repository's layout, or a missing pack directory), so a power loss soon
# after can drop that directory with every file synced into it. recheck:
# remove the patch once the pinned restic syncs those parents itself.
{ restic }:
restic.overrideAttrs (old: {
  patches = (old.patches or [ ]) ++ [ ./restic-directory-sync.patch ];
})
