#!bin/bash

# add a user 
sudo adduser testuser1
su testuser1



# add a group 
sudo groupadd writer
sudo usermod -a -G writer testuser1
hadoop fs -chgrp -R writer /mydir
hadoop fs -chmod -R 770 /mydir


# Acls 
hadoop fs -setfacl -m user:testuser2:--x /mydir
hadoop fs -getfacl /mydir/test.txt

# remove acl permissions 
hadoop fs -setfacl -x user:testuser2 /mydir

hadoop fs -setfacl -x user:testuser2 /mydir/test.txt



# KMS Node 1 
ssh hadoopuser@192.168.56.6
hadoop --daemon start kms


# encrypt a folder inside hadoop 
hadoop key create genkey
hadoop fs -mkdir /general
hdfs crypto -createZone -keyName genkey -path /general


