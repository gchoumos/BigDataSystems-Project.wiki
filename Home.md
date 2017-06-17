# Big Data Systems Project

In this project we are going to analyze Aviation Data using Google's Compute Engine and the following tools:
- Pig
- HCatalog
- Apache Hive
- Tableau


## Step 1: Downloading our data on the virtual machine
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

We will see a bit further below what these data correspond to and which parts of it we are going to actually use.

![Alt](images/bds_project_diagram.png)


