#!/usr/bin/env bash
# The machines of the campaign every_row_is_accounted_for_whatever_stops, when OUTBOX_MACHINES is this file. Linux, with `sudo` without a password:
# the database and the engine have a disk each, in ext4, and a network between them. For a container or a machine that has nothing else to do.
#
#   install <directory> <name>...    moves these directories to a disk each; nobody uses them
#   cut <directory> <name>...        their power is cut: they come back with what their disk had received. Nobody uses them any more
#   network <port> <all|answers|some|none>    what the network loses, in silence: everything, what the database says, one packet in three, nothing
#   remove <directory> <name>...     unmounts them
set -euo pipefail

action=$1 place=$2
shift 2

attach() { # <directory>. Without the periodic writes of ext4, what was not synchronized is lost more often
  sudo mount -o loop,commit=300 "$1.disk" "$1"
}

lose() { # <what iptables needs to know>
  sudo iptables -w -A INPUT -i lo -p tcp "$@" -j DROP
}

case $action in
install)
  for name in "$@"; do
    directory=$place/$name
    truncate -s 4G "$directory.disk"
    mkfs.ext4 -q -E "root_owner=$(id -u):$(id -g)" "$directory.disk"
    mv "$directory" "$directory.former"
    mkdir "$directory"
    attach "$directory"
    sudo rmdir "$directory/lost+found"
    cp -a "$directory.former/." "$directory/"
    chmod 700 "$directory"
    sync -f "$directory"
    rm -r "$directory.former"
  done
  ;;
cut)
  # All of them at the same moment, before the end of a mount writes what was in memory.
  for name in "$@"; do cp --sparse=always "$place/$name.disk" "$place/$name.after"; done
  for name in "$@"; do
    # The last processes of the database end a little after its first one.
    for _ in $(seq 100); do sudo umount "$place/$name" 2> /dev/null && break || sleep 0.05; done
    ! mountpoint -q "$place/$name"
    mv "$place/$name.after" "$place/$name.disk"
    attach "$place/$name"
  done
  ;;
network)
  while sudo iptables -w -S INPUT | grep -q -- "--[ds]port $place "; do
    rule=$(sudo iptables -w -S INPUT | grep -m1 -- "--[ds]port $place ")
    # shellcheck disable=SC2086
    sudo iptables -w -D ${rule#-A }
  done
  case $1 in
  all) lose --sport "$place" && lose --dport "$place" ;;
  answers) lose --sport "$place" ;;
  some) lose --sport "$place" -m statistic --mode random --probability 0.3 && lose --dport "$place" -m statistic --mode random --probability 0.3 ;;
  none) ;;
  esac
  ;;
remove)
  for name in "$@"; do
    sudo umount -l "$place/$name" || true
  done
  ;;
esac
