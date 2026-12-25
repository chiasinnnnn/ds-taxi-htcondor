#!/bin/bash
# Adapted from: NET3204 Practical 03/04, HTCondor & Gluster docs; AI-assisted (for troubleshooting)
# setup/m2_storage.sh - NET3204 storage setup (M2: GlusterFS, S3, NFS)
# Record of commands run. Run each section on the node named.
# Gluster: replica 3 on exec1, exec2, exec3 (replica 2 until exec3 joined, 16-17 Dec)
# Ubuntu 24.04, GlusterFS 11.1, us-east-1

## 1. exec1, exec2: install Gluster + prepare 30 GB brick disk
sudo apt update && sudo apt install -y glusterfs-server xfsprogs
sudo systemctl enable --now glusterd
lsblk                                   # target: 30G disk with no mountpoint (nvme1n1)
sudo mkfs.xfs -i size=512 /dev/nvme1n1
sudo mkdir -p /data/brick1
UUID=$(sudo blkid -s UUID -o value /dev/nvme1n1)
echo "UUID=$UUID /data/brick1 xfs defaults,nofail 0 0" | sudo tee -a /etc/fstab
sudo mount -a && sudo mkdir -p /data/brick1/gv0

## 2. exec1 only: create volume gv0 (replica 2)
sudo gluster peer probe exec2
sudo gluster peer status
sudo gluster volume create gv0 replica 2 exec1:/data/brick1/gv0 exec2:/data/brick1/gv0
# answered y to split-brain warning (replica 2 is temporary)
sudo gluster volume start gv0 && sudo gluster volume info

## 3. Mount /mnt/gluster
# submit, exec1, exec2:
sudo mkdir -p /mnt/gluster
# exec1, exec2:
echo 'localhost:/gv0 /mnt/gluster glusterfs defaults,_netdev,x-systemd.requires=glusterd.service,x-systemd.automount 0 0' | sudo tee -a /etc/fstab
# submit:
sudo apt install -y glusterfs-client
# x-systemd.automount added after the 11 Dec boot-order issue (mounts on first use)
echo 'exec1:/gv0 /mnt/gluster glusterfs defaults,_netdev,x-systemd.automount,backup-volfile-servers=exec2 0 0' | sudo tee -a /etc/fstab
# submit, exec1, exec2:
sudo systemctl daemon-reload && sudo mount -a

## 4. exec1, exec2: advertise HasGluster to HTCondor (ClassAd matchmaking)
echo -e 'HasGluster = True\nSTARTD_ATTRS = $(STARTD_ATTRS) HasGluster' | sudo tee /etc/condor/config.d/97-storage.conf
sudo condor_reconfig
# submit check:
condor_status -af Machine HasGluster

## 5. submit: project folder + replication test
sudo mkdir -p /mnt/gluster/ds
sudo chown ubuntu:ubuntu /mnt/gluster/ds && sudo chmod 755 /mnt/gluster/ds
echo hello > /mnt/gluster/ds/test.txt
# exec1, exec2 (read only): ls /data/brick1/gv0/ds/
# reboot test on exec2: sudo reboot; then sudo gluster volume status && ls /mnt/gluster/ds

## 6. submit: S3 bucket
aws s3 mb s3://ds-taxi-htcondor-2026 && aws s3 ls

## 7. NFS fallback (for NFS vs Gluster benchmark)
# submit (server):
sudo apt install -y nfs-kernel-server
sudo mkdir -p /srv/nfs/ds && sudo chown ubuntu:ubuntu /srv/nfs/ds
echo '/srv/nfs/ds 172.31.0.0/16(rw,sync,no_subtree_check)' | sudo tee -a /etc/exports
sudo exportfs -a && showmount -e localhost
# exec1, exec2 (clients):
sudo apt install -y nfs-common && sudo mkdir -p /mnt/nfs
echo 'submit:/srv/nfs/ds /mnt/nfs nfs defaults,_netdev 0 0' | sudo tee -a /etc/fstab
sudo systemctl daemon-reload && sudo mount -a

## 8. exec3 joins: upgrade gv0 to replica 3 (17 Dec 2026)
# exec3: section 1 (brick disk), then check: ls /data/brick1  -> gv0
# exec1 (wait until peer status shows exec3 "Peer in Cluster" before add-brick):
sudo gluster peer probe exec3
sudo gluster peer status
sudo gluster volume add-brick gv0 replica 3 exec3:/data/brick1/gv0
sudo gluster volume heal gv0 full
sudo gluster volume heal gv0 info        # 0 entries on all 3 bricks
sudo gluster volume info                 # Number of Bricks: 1 x 3 = 3
# exec3: Gluster mount, NFS client, HasGluster (same as sections 3, 7, 4)
sudo mkdir -p /mnt/gluster /mnt/nfs
echo 'localhost:/gv0 /mnt/gluster glusterfs defaults,_netdev,x-systemd.requires=glusterd.service,x-systemd.automount 0 0' | sudo tee -a /etc/fstab
echo 'submit:/srv/nfs/ds /mnt/nfs nfs defaults,_netdev 0 0' | sudo tee -a /etc/fstab
sudo systemctl daemon-reload && sudo mount -a
echo -e 'HasGluster = True\nSTARTD_ATTRS = $(STARTD_ATTRS) HasGluster' | sudo tee /etc/condor/config.d/97-storage.conf
sudo condor_reconfig
# submit: exec3 added as a backup volfile server
sudo sed -i 's/backup-volfile-servers=exec2 /backup-volfile-servers=exec2:exec3 /' /etc/fstab
sudo systemctl daemon-reload
# Heal full: started 05:07:55 UTC, last file healed 05:10:06 (2 min 11 s, ~14 GB);
# exec3 brick 14G, same as exec1.

## Issues fixed
# SSH "Operation timed out" -> Learner Lab session had ended and instances were stopped;
# M1 restarted the lab, submit public IP changed, updated HostName in ~/.ssh/config.
# Home network showed an IPv6 address -> used curl -4 ifconfig.me to get the IPv4 for the SG rule.
# mount "(hint) fstab has been modified" -> ran sudo systemctl daemon-reload.
# add-brick failed "Host exec3 is not in 'Peer in Cluster' state" -> ran in the same second
#   as peer probe; waited for "Peer in Cluster" in peer status, then reran add-brick.