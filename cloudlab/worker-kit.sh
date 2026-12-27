#!/bin/bash
# Optional for dedicated Ubuntu 24.04 nodes. Keep distro helpers and one
# in-memory AppArmor profile scoped to this deployment. No global sysctls.
set -euo pipefail
umask 077
. /etc/os-release
[[ "$ID" == ubuntu && "$VERSION_ID" == 24.04 && $(uname -m) == x86_64 && $UID -ne 0 ]]
label=$1 action=$2
[[ $label =~ ^[a-f0-9]{12}$ ]]
dir=/opt/memoven-$label
profile=memoven-$label
if [[ $action == remove ]]; then
    sudo -n true
    if ! sudo -n test -e "$dir"; then exit 0; fi
    sudo -n test ! -L "$dir"
    sudo -n test -f "$dir/owner-$UID"
    if sudo -n test -f "$dir/profile"; then
        if sudo -n grep -q "^$profile " /sys/kernel/security/apparmor/profiles; then
            sudo -n apparmor_parser -K -R "$dir/profile"
        fi
    fi
    sudo -n rm -r --one-file-system -- "$dir"
    exit 0
fi
[[ $action == install ]]
# Pin the stock uidmap package from the signed Ubuntu noble-updates archive.
uidmap=uidmap_4.13+dfsg1-4ubuntu3.4_amd64.deb
sha=4e3f798ae6e207380e303356525869afaba1ccdb664e4cefa74e34c9478f610f
rk=bd7faf198480d5934f170959ab6a81392ed9d768c08e34a43b36dd974b7b1257
if ! (command -v newuidmap && command -v newgidmap); then
    curl -q -fsSL --proto '=https' --retry 2 --max-time 90 \
        "https://archive.ubuntu.com/ubuntu/pool/main/s/shadow/$uidmap" -o kit.deb
    echo "$sha  kit.deb" | sha256sum -c -
fi
echo "$rk  build/bin/rootlesskit" | sha256sum -c -
sudo -n mkdir -m 0700 "$dir"
sudo -n touch "$dir/owner-$UID"
if [[ -f kit.deb ]]; then
    sudo -n install -m 0600 kit.deb "$dir/kit.deb"
    echo "$sha  $dir/kit.deb" | sudo -n sha256sum -c -
    sudo -n dpkg-deb -x "$dir/kit.deb" "$dir/tools"
fi
sudo -n install -m 0555 build/bin/rootlesskit "$dir/rootlesskit"
echo "$rk  $dir/rootlesskit" | sudo -n sha256sum -c -
if [[ $(cat /proc/sys/kernel/apparmor_restrict_unprivileged_userns) == 1 ]]; then
    sudo -n tee "$dir/profile" >/dev/null <<EOF
abi <abi/4.0>,
include <tunables/global>
profile $profile $dir/rootlesskit flags=(unconfined) {
    userns,
}
EOF
    sudo -n apparmor_parser -K -a "$dir/profile"
fi
sudo -n chgrp "$(id -g)" "$dir"
sudo -n chmod 0710 "$dir"
printf 'export PATH="%s/tools/usr/bin:$PATH"\nexport MEMOVEN_ROOTLESSKIT="%s/rootlesskit"\n' "$dir" "$dir" > worker-env.sh
