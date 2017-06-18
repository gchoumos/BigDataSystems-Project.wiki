# Big Data Systems Project

In this project we are going to analyze Aviation Data using Google's Compute Engine and the following tools:
- Pig
- HCatalog
- Apache Hive
- Tableau


## Step 1: Prerequisites/Preparation

### 1.1 Downloading our data on the virtual machine
The dataset that we want to use is publicly available through google drive and comes from the U.S. Department of Transportation’s Bureau of Transportation Statistics. In order to download it directly on our virtual machie we are going to use a python script (under the name gdown.py) that takes care of the intermediate steps required in order to go through the virus scan messages and the corresponding redirections.
```python
# This python script helps us download large files from Google Drive, handling the warnings and redirections.
import requests
import sys

def download_file_from_google_drive(id, destination):
	URL = "https://docs.google.com/uc?export=download"
	session = requests.Session()
	response = session.get(URL, params = { 'id' : id }, stream = True)
	token = get_confirm_token(response)
	if token:
			params = { 'id' : id, 'confirm' : token }
			response = session.get(URL, params = params, stream = True)
	save_response_content(response, destination)    


def get_confirm_token(response):
	for key, value in response.cookies.items():
			if key.startswith('download_warning'):
					return value
	return None

def save_response_content(response, destination):
	CHUNK_SIZE = 32768
	with open(destination, "wb") as f:
			for chunk in response.iter_content(CHUNK_SIZE):
					if chunk: # filter out keep-alive new chunks
							f.write(chunk)
if __name__ == "__main__":
	file_id = 'TAKE ID FROM SHAREABLE LINK'
	file_id = sys.argv[1]
	destination = './'
	destination = sys.argv[2]
	download_file_from_google_drive(file_id, destination)
```
Let's run the tool with the URL that the dataset we want lives at. First argument is the id in the download URL and the second is the file we want to be created ([this is the original URL](https://docs.google.com/uc?export=download&id=0B_Qjau8wv1KoWTVDUVFOdzlJNWM)). Then have a peek on the downloaded file to verify that the data and structure look ok.

```bash
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# python gdown.py "0B_Qjau8wv1KoWTVDUVFOdzlJNWM" /home/g_choumos/bds_project/BigDataSystems-Project/delayed-flights.csv

root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# ll
total 242172
drwxr-xr-x 3 root root      4096 Jun 17 09:17 ./
drwxr-xr-x 3 root root      4096 Jun 17 08:36 ../
-rw-r--r-- 1 root root 247963212 Jun 17 09:17 delayed-flights.csv
-rwxr--r-- 1 root root      1009 Jun 17 09:17 gdown.py*
drwxr-xr-x 8 root root      4096 Jun 17 08:43 .git/
-rw-r--r-- 1 root root       199 Jun 17 08:43 README.md

root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# head delayed-flights.csv 
,Year,Month,DayofMonth,DayOfWeek,DepTime,CRSDepTime,ArrTime,CRSArrTime,UniqueCarrier,FlightNum,TailNum,ActualElapsedTime,CRSElapsedTime,AirTime,ArrDelay,DepDelay,Origin,Dest,Distance,TaxiIn,TaxiOu
t,Cancelled,CancellationCode,Diverted,CarrierDelay,WeatherDelay,NASDelay,SecurityDelay,LateAircraftDelay
0,2008,1,3,4,2003.0,1955,2211.0,2225,WN,335,N712SW,128.0,150.0,116.0,-14.0,8.0,IAD,TPA,810,4.0,8.0,0,N,0,,,,,
1,2008,1,3,4,754.0,735,1002.0,1000,WN,3231,N772SW,128.0,145.0,113.0,2.0,19.0,IAD,TPA,810,5.0,10.0,0,N,0,,,,,
2,2008,1,3,4,628.0,620,804.0,750,WN,448,N428WN,96.0,90.0,76.0,14.0,8.0,IND,BWI,515,3.0,17.0,0,N,0,,,,,
4,2008,1,3,4,1829.0,1755,1959.0,1925,WN,3920,N464WN,90.0,90.0,77.0,34.0,34.0,IND,BWI,515,3.0,10.0,0,N,0,2.0,0.0,0.0,0.0,32.0
5,2008,1,3,4,1940.0,1915,2121.0,2110,WN,378,N726SW,101.0,115.0,87.0,11.0,25.0,IND,JAX,688,4.0,10.0,0,N,0,,,,,
6,2008,1,3,4,1937.0,1830,2037.0,1940,WN,509,N763SW,240.0,250.0,230.0,57.0,67.0,IND,LAS,1591,3.0,7.0,0,N,0,10.0,0.0,0.0,0.0,47.0
10,2008,1,3,4,706.0,700,916.0,915,WN,100,N690SW,130.0,135.0,106.0,1.0,6.0,IND,MCO,828,5.0,19.0,0,N,0,,,,,
11,2008,1,3,4,1644.0,1510,1845.0,1725,WN,1333,N334SW,121.0,135.0,107.0,80.0,94.0,IND,MCO,828,6.0,8.0,0,N,0,8.0,0.0,0.0,0.0,72.0
15,2008,1,3,4,1029.0,1020,1021.0,1010,WN,2272,N263WN,52.0,50.0,37.0,11.0,9.0,IND,MDW,162,6.0,9.0,0,N,0,,,,,
```

We will see in the next sessions what these data correspond to and which parts of it we are going to actually use.

### 1.2 - Java and Hadoop Installation
A detailed walkthrough for Java and Hadoop installations is already provided by the lesson's wiki pages. Since we are going to use the same VMs for this project, the process needs not be repeated here.

### 1.3 - Pig Installation
Download pig
```
cd ..
root@s01:/home/g_choumos/bds_project# wget http://apache.forthnet.gr/pig/pig-0.17.0/pig-0.17.0.tar.gz
```

Untar the downloaded tarball
```
root@s01:/home/g_choumos/bds_project# tar zxf pig-0.17.0.tar.gz
root@s01:/home/g_choumos/bds_project# ll
total 225220
drwxr-xr-x  4 root      root           4096 Jun 17 11:18 ./
drwxr-xr-x  7 g_choumos g_choumos      4096 Jun 17 08:35 ../
drwxr-xr-x  4 root      root           4096 Jun 17 10:08 BigDataSystems-Project/
drwxr-xr-x 16 root      root           4096 Jun  2 13:42 pig-0.17.0/
-rw-r--r--  1 root      root      230606579 Jun 16 18:10 pig-0.17.0.tar.gz
```

Move the extracted folder in the same directory that Hadoop and Java are installed
```
root@s01:/home/g_choumos/bds_project# mv pig-0.17.0 /opt
```
### 1.4 - Pig Configuration
We'll need to add some variables in `.bashrc`
* `PIG_HOME` will hold the path to the pig installation
* `PATH` will be appended with it
* `PIG_CLASSPATH` is the directory that contains the core-site.xml, hdfs-site.xml and mapred-site.xml files

So open up bash with and append the following
```
export PIG_HOME=/opt/pig-0.17.0
export PATH=$PATH:/opt/pig-0.17.0/bin
export PIG_CLASSPATH=$HADOOP_HOME/etc/hadoop
```
Then source it manually to let it know of your additions
```
root@s01:~# source ~/.bashrc
```

Time to verify whether the installation was successful
```
root@s01:~# pig -version
Apache Pig version 0.17.0 (r1797386) 
compiled Jun 02 2017, 15:41:58
```
Seems good!

### 1.5 - Installing Apache Hive
Download Apache Hive
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# wget http://apache.forthnet.gr/hive/hive-1.2.2/apache-hive-1.2.2-bin.tar.gz
```

Extract it
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# tar zxf apache-hive-1.2.2-bin.tar.gz
```

Move the extracted folder into the directory where hadoop, java and pig are
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# mv apache-hive-1.2.2-bin/ /opt
```

We now need to add a few more variables to our .bashrc file. So open it
```
vi ~/.bashrc
```
and append it with the following
```
export HIVE_HOME=/opt/apache-hive-1.2.2-bin/
export PATH=$PATH:$HIVE_HOME/bin
export CLASSPATH=$CLASSPATH:$HADOOP_HOME/lib/*:
export CLASSPATH=$CLASSPATH:/opt/apache-hive-1.2.2-bin/lib/*:
```
then source `.bashrc` to let it know of our changes
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# source ~/.bashrc
```

### 1.6 - Hive configuration
Create a `hive-env.sh` file by copying from the template
```
cp $HIVE_HOME/conf/hive-env.sh.template $HIVE_HOME/conf/hive-env.sh
```

Edit it by appending the following
```
export HADOOP_HOME=/opt/hadoop-2.7.3
```

*******************************************************
**** FROM HERE --> SECTION CHANGED TO POSTGRESQL ******
*******************************************************
### 1.7 - Download and install Derby
```
wget http://archive.apache.org/dist/db/derby/db-derby-10.4.2.0/db-derby-10.4.2.0-bin.tar.gz
tar zxvf db-derby-10.4.2.0-bin.tar.gz
```

Then move the directory under /opt
```
 mv db-derby-10.4.2.0-bin /opt/
```

Append `~/.bashrc` with the following
```
export DERBY_HOME=/opt/db-derby-10.4.2.0-bin
export PATH=$PATH:$DERBY_HOME/bin
export CLASSPATH=$CLASSPATH:$DERBY_HOME/lib/derby.jar:$DERBY_HOME/lib/derbytools.jar
```

and source it to let it know
```
source ~/.bashrc
```

Now create a directory to store the metastore
```
mkdir $DERBY_HOME/data
```

### 1.8 - Configure Metastore of Hive
This is in order to let Hive know where the database is.

Edit the `hive-site.xml`
```
cp hive-default.xml.template hive-site.xml
vi hive-site.xml
```

Add the following between `<configuration>` and `</configuration>`
```xml
<property>
   <name>hive.querylog.location</name>
   <value>/tmp/hive</value>
   <description>Location of Hive run time structured log file</description>
</property>

<property>
   <name>hive.exec.local.scratchdir</name>
   <value>/tmp/hive</value>
   <description>Local scratch space for Hive jobs</description>
</property>

<property>
   <name>hive.downloaded.resources.dir</name>
   <value>/tmp/hive</value>
   <description>Temporary local directory for added resources in the remote file system.</description>
</property>
```

Now create a file named `jpox.properties` and add the following in it:
```
javax.jdo.PersistenceManagerFactoryClass =

org.jpox.PersistenceManagerFactoryImpl
org.jpox.autoCreateSchema = false
org.jpox.validateTables = false
org.jpox.validateColumns = false
org.jpox.validateConstraints = false
org.jpox.storeManagerType = rdbms
org.jpox.autoCreateSchema = true
org.jpox.autoStartMechanismMode = checked
org.jpox.transactionIsolation = read_committed
javax.jdo.option.DetachAllOnCommit = true
javax.jdo.option.NontransactionalRead = true
javax.jdo.option.ConnectionDriverName = org.apache.derby.jdbc.ClientDriver
javax.jdo.option.ConnectionURL = jdbc:derby://hadoop1:1527/metastore_db;create = true
javax.jdo.option.ConnectionUserName = APP
javax.jdo.option.ConnectionPassword = mine
```
********************************************************
**** UNTIL HERE --> SECTION CHANGED TO POSTGRESQL ******
********************************************************
### 1.7 - Download and install Postgresql
```
sudo apt-get install postgresql
```

If you don't get the following config results, change, then edit the `postgresql.conf` file accordingly
```
cat /etc/postgresql/9.5/main/postgresql.conf | grep -e listen -e standard_conforming_strings
listen_addresses = '*'
standard_conforming_strings = off
```

Start the PostgreSQL Server
```
sudo service postgresql start
```

Install the PostgreSQL JDBC driver
```
sudo apt-get install libpostgresql-jdbc-java
```

and create a symlink to the Hive lib directory
```
ln -s /usr/share/java/postgresql-jdbc4.jar /opt/apache-hive-1.2.2-bin/lib/postgresql-jdbc4.jar
```

Create the Metastore database and user account
```
sudo -u postgres psql
postgres=# CREATE USER hiveuser WITH PASSWORD 'mypassword';
postgres=# CREATE DATABASE metastore;
postgres=# \c metastore;
You are now connected to database 'metastore'.
postgres=# \i /opt/apache-hive-1.2.2-bin/scripts/metastore/upgrade/postgres/hive-schema-1.2.0.postgres.sql
```

Grant permission to the user `hiveuser` to all the metastore tables
```
sudo -u postgres psql
metastore=# \c metastore
metastore=# \pset tuples_only on
metastore=# \o /tmp/grant-privs
metastore=#   SELECT 'GRANT SELECT,INSERT,UPDATE,DELETE ON "'  || schemaname || '". "' ||tablename ||'" TO hiveuser ;'
metastore-#   FROM pg_tables
metastore-#   WHERE tableowner = CURRENT_USER and schemaname = 'public';
metastore=# \o
metastore=# \pset tuples_only off
metastore=# \i /tmp/grant-privs
```

Verify connection to the db
```
psql -h localhost -U hiveuser -d metastore
```

### 1.8 - Configure the metastore service to communicate with the PostgreSQL database
This is in order to let Hive know where the database is.

Edit the `hive-site.xml`
```
cp hive-default.xml.template hive-site.xml
vi hive-site.xml
```

Set/Update the following properties
```xml
<property>
  <name>javax.jdo.option.ConnectionURL</name>
  <value>jdbc:postgresql://localhost/metastore</value>
</property>
 
<property>
  <name>javax.jdo.option.ConnectionDriverName</name>
  <value>org.postgresql.Driver</value>
</property>
 
<property>
  <name>javax.jdo.option.ConnectionUserName</name>
  <value>hiveuser</value>
</property>
 
<property>
  <name>javax.jdo.option.ConnectionPassword</name>
  <value>mypassword</value>
</property>
 
<property>
  <name>datanucleus.autoCreateSchema</name>
  <value>false</value>
</property>

<property>
  <name>hive.metastore.uris</name>
  <value>thrift://127.0.0.1:9083</value>
  <description>IP address (or fully-qualified domain name) and port of the metastore host</description>
</property>

<property>
<name>hive.metastore.schema.verification</name>
<value>true</value>
</property>
```

Test connectivity to the metastore
```
hive –e “show tables;”
```

Add the following between `<configuration>` and `</configuration>`
```xml
<property>
   <name>hive.querylog.location</name>
   <value>/tmp/hive</value>
   <description>Location of Hive run time structured log file</description>
</property>

<property>
   <name>hive.exec.local.scratchdir</name>
   <value>/tmp/hive</value>
   <description>Local scratch space for Hive jobs</description>
</property>

<property>
   <name>hive.downloaded.resources.dir</name>
   <value>/tmp/hive</value>
   <description>Temporary local directory for added resources in the remote file system.</description>
</property>
```


### 1.9 - Some extra jars that we will need for HCatalog
We'll use the Google Drive downloader script we used earlier
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# python gdown.py "0ByJLBTmJojjzTW9Vc2VVRGJSMlk" /home/g_choumos/bds_project/BigDataSystems-Project/slf4j-api-*.jar
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# python gdown.py "0ByJLBTmJojjzUkw4NlhhdXdzRkE" /home/g_choumos/bds_project/BigDataSystems-Project/hive-hcatalog-hbase-storage-hand
ler-0.13.1.jar
```

Move the first one to the `$HIVE_HOME/lib` directory
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# mv slf4j-api-\*.jar $HIVE_HOME/lib/
```

And the second one into the hcatalog lib
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# mv hive-hcatalog-hbase-storage-handler-0.13.1.jar $HIVE_HOME/hcatalog/share/hcatalog/
```

Append the following to `.bashrc`
```
#SET HCAT_HOME
export HCAT_HOME=$HIVE_HOME/hcatalog
export PATH=$PATH:$HCAT_HOME/bin
```

And source it to make it aware of our changes
```
root@s01:/home/g_choumos# source ~/.bashrc
```

### Overview of our next steps
[[https://github.com/gchoumos/BigDataSystems-Project/blob/master/images/bds_project_diagram.png|alt=Project Overview]]


## Step 2: Transfer the data to the Hadoop filesystem

We need to start hadoop first
```
$HADOOP_HOME/sbin/start-dfs.sh
```

Output:
```
s01: starting namenode, logging to /opt/hadoop-2.7.3/logs/hadoop-root-namenode-s01.out
s03: starting datanode, logging to /opt/hadoop-2.7.3/logs/hadoop-root-datanode-s03.out
s02: starting datanode, logging to /opt/hadoop-2.7.3/logs/hadoop-root-datanode-s02.out
Starting secondary namenodes [0.0.0.0]
0.0.0.0: starting secondarynamenode, logging to /opt/hadoop-2.7.3/logs/hadoop-root-secondarynamenode-s01.out
```

Then yarn
```
$HADOOP_HOME/sbin/start-yarn.sh
```

And then history server
```
$HADOOP_HOME/sbin/mr-jobhistory-daemon.sh start historyserver
```

Then, create a new directory on the Hadoop filesystem and transfer the raw data in there
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# hdfs dfs -mkdir /bds_project
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# hdfs dfs -put delayed-flights.csv /bds_project
```
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# hdfs dfs -ls /bds_project
Found 1 items
-rw-r--r--   2 root supergroup  247963212 2017-06-17 10:36 /bds_project/delayed-flights.csv
```

## Step 3: Using Pig to pre-process the data

Start pig specifying that it will use HCatalog
```
root@s01:~# cd /home/g_choumos/bds_project/BigDataSystems-Project
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# pig -useHCatalog
```
Output - Pig starting and showing the grunt prompt
```
17/06/17 14:37:39 INFO pig.ExecTypeProvider: Trying ExecType : LOCAL
17/06/17 14:37:39 INFO pig.ExecTypeProvider: Trying ExecType : MAPREDUCE
17/06/17 14:37:39 INFO pig.ExecTypeProvider: Picked MAPREDUCE as the ExecType
2017-06-17 14:37:39,639 [main] INFO  org.apache.pig.Main - Apache Pig version 0.17.0 (r1797386) compiled Jun 02 2017, 15:41:58
2017-06-17 14:37:39,639 [main] INFO  org.apache.pig.Main - Logging error messages to: /home/g_choumos/pig_1497710259637.log
2017-06-17 14:37:39,657 [main] INFO  org.apache.pig.impl.util.Utils - Default bootup file /root/.pigbootup not found
2017-06-17 14:37:40,211 [main] INFO  org.apache.hadoop.conf.Configuration.deprecation - mapred.job.tracker is deprecated. Instead, use mapreduce.jobtracker.address
2017-06-17 14:37:40,211 [main] INFO  org.apache.pig.backend.hadoop.executionengine.HExecutionEngine - Connecting to hadoop file system at: hdfs://s01:9000
2017-06-17 14:37:40,750 [main] INFO  org.apache.pig.backend.hadoop.executionengine.HExecutionEngine - Connecting to map-reduce job tracker at: s01:54311
2017-06-17 14:37:41,125 [main] INFO  org.apache.pig.PigServer - Pig Script ID for the session: PIG-default-35a484cb-8a95-4651-a69d-c2188b328191
2017-06-17 14:37:41,125 [main] WARN  org.apache.pig.PigServer - ATS is disabled since yarn.timeline-service.enabled set to false
grunt> 
```

We want to handle a CSV file, so we'll register piggybank.jar which holds useful relevant functionality.
```
grunt> REGISTER /opt/pig-0.17.0/lib/piggybank.jar
```

Then load the data from the CSV using a class from piggybank which can handle well headers and double quotes.
```
grunt> REL_A = load '/bds_project/delayed-flights.csv' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',','NO_MULTILINE','UNIX','SKIP_INPUT_HEADER');
```

There are many columns in our data but we will only need a few of them. This will lead to great improvement in the processing time that will be required. In particular, we are going to keep only the following:
- year
- month
- flight number
- origin
- destination
- cancellation flag
- cancellation code
- diversion

So let's create a new relationship that will only hold these
```
grunt> REL_B = FOREACH REL_A GENERATE (int)$1 AS year, (int)$2 AS month, (int)$10 AS flight_num, (chararray)$17 AS origin, (chararray)$18 AS destination, (int)$22 AS cancelled, (chararray)$23 as cancel_code, (int)$24 as diversion;
```

Then, as a last step, because of the fact that we are not interested in the rows that hold null values, we are going to ignore them and store the rest in a new relationship
```
grunt> REL_C = FILTER REL_B BY (year IS NOT NULL) AND (month IS NOT NULL) AND (flight_num IS NOT NULL) AND (origin 
IS NOT NULL) AND (destination IS NOT NULL) AND (cancelled IS NOT NULL) AND (cancel_code IS NOT NULL) AND (diversion
 IS NOT NULL);
```


## Step 4 - Load the pre-processed data from Pig to Hive using HCatalog

Start hive metastore service as a background process
```
root@s01:/home/g_choumos/bds_project/BigDataSystems-Project# hive --service metastore &
```

Now create a hive table using the schema we earlier pre-processed in Pig. Notice that we maintain the same order.
```
hive> create table aviation(
> year INT,
> month INT,
> flight_num INT,
> origin STRING,
> destination STRING,
> cancelled INT,
> cancel_code STRING,
> diversion INT)
> ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE;
OK
Time taken: 1.146 seconds
```
Issue this command to Pig to register the hcatalog jar
```
grunt> REGISTER /opt/apache-hive-1.2.2-bin/hcatalog/share/hcatalog/hive-hcatalog-core-1.2.2.jar
```

We are going to issue the following command to Pig in order to load data into Hive
```
grunt> STORE REL_C INTO 'aviation' USING org.apache.hive.hcatalog.pig.HCatStorer();
```

After that you can check through hive that the data have been indeed loaded.
```
hive> select count(*) from aviation;
```
Output
```
...
OK
1936758
Time taken: 28.414 seconds, Fetched: 1 row(s)
```

Get the first 10 rows as a sample
```
hive> select * from aviation limit 10;
```
Output
```
OK
2008    1       335     IAD     TPA     0       N       0
2008    1       3231    IAD     TPA     0       N       0
2008    1       448     IND     BWI     0       N       0
2008    1       3920    IND     BWI     0       N       0
2008    1       378     IND     JAX     0       N       0
2008    1       509     IND     LAS     0       N       0
2008    1       100     IND     MCO     0       N       0
2008    1       1333    IND     MCO     0       N       0
2008    1       2272    IND     MDW     0       N       0
2008    1       675     IND     PHX     0       N       0
Time taken: 0.09 seconds, Fetched: 10 row(s)
```

## Step 5 - Process the data using Apache Hive

There are a few distinct types of cancellations to a flight according to the Bureau of Transportation Statistics. The main ones in our database are ( source: http://bit.ly/2rEL0hT )
* **A** for Airline Carrier - Circumstances within the airline's control (e.g. maintenance or crew problems, aircraft cleaning, baggage loading, fueling, etc.)
* **B** for Bad Weather - Significant meteorological conditions (actual or forecasted) that, in the judgment of the carrier, delays or prevents the operation of a flight such as tornado, blizzard or hurricane.
* **C** for NAS (National Aviation System) -  Delays and cancellations attributable to the national aviation system that refer to a broad set of conditions, such as non-extreme weather conditions, airport operations, heavy traffic volume, and air traffic control.
* **D** for Security - Delays or cancellations caused by evacuation of a terminal or concourse, re-boarding of aircraft because of security breach, inoperative screening equipment and/or long lines in excess of 29 minutes at screening areas.


So, let's check first which month was the one on which the most cancellations happened because of the A cancellation code.
```
hive> select month, count(cancelled) as sum from aviation where cancelled=1 and cancel_code='A' group by month order by sum desc limit 1;
```
Output - It's December with 172 cancellations.
```
...
MapReduce Jobs Launched: 
Stage-Stage-1: Map: 1  Reduce: 1   Cumulative CPU: 7.82 sec   HDFS Read: 49960137 HDFS Write: 154 SUCCESS
Stage-Stage-2: Map: 1  Reduce: 1   Cumulative CPU: 2.56 sec   HDFS Read: 4770 HDFS Write: 7 SUCCESS
Total MapReduce CPU Time Spent: 10 seconds 380 msec
OK
12      172
Time taken: 46.108 seconds, Fetched: 1 row(s)
```

Now as another example, let's get the top ten routes with the maximum number of diversions. The result will be in the format of Origin - Destination - Number of diversions
```
hive> select origin, destination, count(diversion) as total from aviation where diversion=1 group by origin, destination order by total desc limit 10;
```

Output
```
...
Hadoop job information for Stage-2: number of mappers: 1; number of reducers: 1
2017-06-18 10:22:27,015 Stage-2 map = 0%,  reduce = 0%
2017-06-18 10:22:33,174 Stage-2 map = 100%,  reduce = 0%, Cumulative CPU 1.44 sec
2017-06-18 10:22:38,306 Stage-2 map = 100%,  reduce = 100%, Cumulative CPU 3.23 sec
MapReduce Total cumulative CPU time: 3 seconds 230 msec
Ended Job = job_1497777249767_0008
MapReduce Jobs Launched: 
Stage-Stage-1: Map: 1  Reduce: 1   Cumulative CPU: 6.58 sec   HDFS Read: 49960289 HDFS Write: 69260 SUCCESS
Stage-Stage-2: Map: 1  Reduce: 1   Cumulative CPU: 3.23 sec   HDFS Read: 74236 HDFS Write: 110 SUCCESS
Total MapReduce CPU Time Spent: 9 seconds 810 msec
OK
ORD     LGA     39
DAL     HOU     35
DFW     LGA     33
ATL     LGA     32
MIA     LGA     31
SLC     SUN     31
ORD     SNA     31
BUR     JFK     29
HRL     HOU     28
BUR     DFW     25
Time taken: 43.942 seconds, Fetched: 10 row(s)
```

Lastly let's get the top 10 visited destinations
```
hive> select destination, count(destination) as times_visited from aviation group by destination order by times_visited desc limit 10;
```

Output
```
...
2017-06-18 10:26:44,988 Stage-2 map = 0%,  reduce = 0%
2017-06-18 10:26:50,111 Stage-2 map = 100%,  reduce = 0%, Cumulative CPU 1.1 sec
2017-06-18 10:26:57,257 Stage-2 map = 100%,  reduce = 100%, Cumulative CPU 3.29 sec
MapReduce Total cumulative CPU time: 3 seconds 290 msec
Ended Job = job_1497777249767_0012
MapReduce Jobs Launched: 
Stage-Stage-1: Map: 1  Reduce: 1   Cumulative CPU: 7.41 sec   HDFS Read: 49959161 HDFS Write: 7365 SUCCESS
Stage-Stage-2: Map: 1  Reduce: 1   Cumulative CPU: 3.29 sec   HDFS Read: 12040 HDFS Write: 102 SUCCESS
Total MapReduce CPU Time Spent: 10 seconds 700 msec
OK
ORD     108984
ATL     106898
DFW     70657
DEN     63003
LAX     59969
EWR     55861
LAS     48858
PHX     47836
SFO     46876
IAH     43905
Time taken: 46.781 seconds, Fetched: 10 row(s)
```

## Step 6 - Visualisation using Zeppelin

Download the Zeppelin tarball, untar and move where the rest of the things are
```
wget http://apache.forthnet.gr/zeppelin/zeppelin-0.7.2/zeppelin-0.7.2-bin-all.tgz
tar zxf zeppelin-0.7.2-bin-all.tgz
mv zeppelin-0.7.2-bin-all /opt
```

```
wget http://archive.apache.org/dist/zeppelin/zeppelin-0.6.0/zeppelin-0.6.0-bin-all.tgz
tar zxf zeppelin-0.6.0-bin-all.tgz
```

Move into the folder and install the interpreter
```
cd /opt/zeppelin-0.7.2-bin-all/
./bin/install-interpreter.sh --all

cd zeppelin-0.6.0-bin-all
./bin/install-interpreter.sh --all
```

Go to the `conf` directory and get a copy of the `zeppelin-env.sh.template` file as `zeppelin-env.sh`
```
cd conf
cp zeppelin-env.sh.template zeppelin-env.sh
``` 

Append it with the following
```
export JAVA_HOME=/opt/jdk1.8.0_101
export ZEPPELIN_PORT=9900
export SPARK_HOME=/opt/spark-2.1.0-bin-hadoop2.7
export HADOOP_CONF_DIR=/opt/hadoop-2.7.3/etc/hadoop/
```

Now start the Zeppelin Server
```
sudo bin/zeppelin-daemon.sh start
```

We'll also need to allow incoming traffic to port 9900
* Go to the Networking section of the Google Cloud Platform
* Select Firewall Rules
* Create a new Firewall Rule and
* Let the ip ranges be 0.0.0.0/0
* Set `tcl:9900` on the ports section
* Save

We are now able to see the zeppelin front end by hitting `http:<external vm ip>:9900`
[[https://github.com/gchoumos/BigDataSystems-Project/blob/master/images/zep.png|alt=Zeppelin frontend]]

Click on the anonymous on top of the page and then on the Interpreters option.

In order to have Hive integrated with Zeppelin we have to do the following:
```
cp -r $HADOOP_HOME/share/hadoop /opt/zeppelin-0.7.2-bin-all/interpreter
cp -r $HIVE_HOME/lib /opt/zeppelin-0.7.2-bin-all/interpreter
```

Then restart Zeppelin
```
cd /opt/zeppelin-0.7.2-bin-all/
sudo ./bin/zeppelin-daemon.sh restart
```

From the Zeppelin front end, create a new note, name it as you like and select the interpreter to be **jdbc**.

Sources and tools used:
1. https://www.tutorialspoint.com/apache_pig/apache_pig_installation.htm1. 
2. https://acadgild.com/blog/aviation-data-analysis-using-apache-hive/
3. https://acadgild.com/blog/aviation-data-analysis-using-apache-pig/
4. https://stackoverflow.com/questions/25010369/wget-curl-large-file-from-google-drive/39225039#39225039
5. https://www.tutorialspoint.com/hive/hive_installation.htm
6. https://www.rita.dot.gov/bts/help/aviation/html/understanding.html
7. https://i.stack.imgur.com/fsW6m.png
8. https://www.draw.io
9. https://acadgild.com/blog/connecting-hive-with-tableau/
10. https://stackoverflow.com/questions/32267359/apache-hive-cannot-connect-to-derbymetastore-db-although-ij-from-derby-can
11. https://stackoverflow.com/questions/28536340/hive-shell-not-opening-when-i-have-hive-site-xml
12. https://www.cloudera.com/documentation/enterprise/5-8-x/topics/cdh_ig_hive_metastore_configure.html