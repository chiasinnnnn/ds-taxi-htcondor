#!/bin/bash
# setup/m1_cluster.sh - NET3204 HTCondor cluster setup (M1)
# Adapted from: NET3204 Practical 03 (HTCondor); HTCondor admin quick start
# (htcondor.readthedocs.io); Run by M1.
# Record of commands run. Run each section on the node named.
# No passwords or private keys are stored here.
# us-east-1, Ubuntu 24.04, t3.medium, SG ds-cluster, LabInstanceProfile
# cm 172.31.31.86 | exec1 172.31.25.127 | exec2 172.31.25.211 | exec3 on 16 Dec

## 1. ALL nodes: hostnames
sudo tee -a /etc/hosts <<'EOF'
172.31.31.86 cm
172.31.28.10 submit
172.31.25.127 exec1
172.31.25.211 exec2
172.31.16.192 exec3
EOF
sudo hostnamectl set-hostname <cm|submit|exec1|exec2>
echo 'preserve_hostname: true' | sudo tee /etc/cloud/cloud.cfg.d/99-keep-hostname.cfg

## 2. Install HTCondor (pool password typed, never saved)
read -s POOLPW
# cm:
curl -fsSL https://get.htcondor.org | sudo GET_HTCONDOR_PASSWORD="$POOLPW" /bin/bash -s -- --no-dry-run --central-manager cm
# submit:
curl -fsSL https://get.htcondor.org | sudo GET_HTCONDOR_PASSWORD="$POOLPW" /bin/bash -s -- --no-dry-run --submit cm
# exec1, exec2:
curl -fsSL https://get.htcondor.org | sudo GET_HTCONDOR_PASSWORD="$POOLPW" /bin/bash -s -- --no-dry-run --execute cm

## 3. Config
# ALL nodes: jobs run as ubuntu
sudo tee /etc/condor/config.d/98-uid.conf <<'EOF'
UID_DOMAIN = ds.cluster
TRUST_UID_DOMAIN = True
EOF
# exec nodes only: partitionable slots
echo 'use FEATURE : PartitionableSlot' | sudo tee /etc/condor/config.d/99-ds.conf
# ALL nodes
sudo systemctl enable condor && sudo systemctl restart condor

## 4. submit + exec nodes: AWS CLI
sudo snap install aws-cli --classic
aws configure set region us-east-1

## 5. submit: test the pool
cat > test.sub <<'EOF'
executable = /usr/bin/id
transfer_executable = false
should_transfer_files = YES
output = out.$(Process)
error  = err.$(Process)
log    = test.log
request_memory = 100MB
queue 6
EOF
condor_submit test.sub
condor_history -af ClusterId ProcId LastRemoteHost

## 6. ALL nodes: team public keys (jeremy, khaishuen, yj)
# appended to ~/.ssh/authorized_keys - see guide Step 7

## 7. submit: read-only GitHub deploy key
ssh-keygen -t ed25519 -f ~/.ssh/github_deploy -N "" -C "ds-submit-host"
printf 'Host github.com\n  IdentityFile ~/.ssh/github_deploy\n' >> ~/.ssh/config
git clone git@github.com:<user>/<repo>.git ~/ds

## Issues fixed
# condor_status timed out to cm:9618 -> SG lacked self-referencing
#   All-traffic rule; added it, restarted condor on exec nodes.
