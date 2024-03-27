BigData with pyspark!

## Partitions:

- To get Default partitions
>>> sc.defaultParallelism : this is used to check the default partitions of the task
4

- Re partition
- This involves shuffle
- This is used to increase partitions

- Coalesce
- This will be used to decrease partition





# **Transformations**

Transformation are 2 types:
1> Narrow Transformations
    These are one to one transformations
2> Wide Transformations
    These are shuffle transformations, usually we see it in "By" kind-a transformations, like "GroupBy".
    All aggregations happen here

## ### Narrow Transformations:

### Map and flatMap:

>>> name = sc.parallelize(["bhanu","prakash"])
>>> name.collect()
['bhanu', 'prakash']
>>> b=name.map(lambda name:(name,1))
>>> b.collect()
[('bhanu', 1), ('prakash', 1)]
>>> 


### Filter:
- To filter a line that start with 'use'

>>> data=sc.textFile("/home/byen/Desktop/file.txt")
>>> rows=data.map(lambda line: line.split(","))
>>> rows.filter(lambda line:"use" in line).collect()
[['use', 'filter', 'transformation', 'here']]


### Map Partition
- It provides the facility to do heavy initialization. for ex: Database connections

>>> a=range(1,10)
>>> b=sc.parallelize(a)
>>> b.collect()
[1, 2, 3, 4, 5, 6, 7, 8, 9]
>>> def f(iterator) : yield sum(iterator)
... 
>>> b.mapPartitions(f).collect()
[3, 7, 11, 24]
>>> 

- To change the default partitions we can specify in the SC.parallelize, for ex:

>>> b=sc.parallelize(a,3)
>>> def f(iterator): yield sum(iterator)
... 
>>> b.mapPartitions(f).collect()
[6, 15, 24]
>>> 

- to check the no of partitions for b, we can use ".getNumPartitions() ":

>>> b.getNumPartitions()
3
>>> 

### Union

>>> rdd1 = sc.parallelize(range(1,10))
>>> rdd2 = sc.parallelize(range(5,15))
>>> rdd1.collect()
[1, 2, 3, 4, 5, 6, 7, 8, 9]
>>> rdd2.collect()
[5, 6, 7, 8, 9, 10, 11, 12, 13, 14]
>>> rdd1.union(rdd2).collect()
[1, 2, 3, 4, 5, 6, 7, 8, 9, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]
>>> 


### Intersection

>>> rdd1.intersection(rdd2).collect()
[8, 9, 5, 6, 7]                                                                 
>>> 

- Now we have a use case where we need to do union but we have to eliminate duplicates, what can we do ?

>>> rdd1.union(rdd2).distinct().collect()
[8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7]
>>> 


### Joins


>>> x=sc.parallelize(("bhanu","prakash","reddy")).map(lambda x:(x,1))
>>> x.collect()
[('bhanu', 1), ('prakash', 1), ('reddy', 1)]
>>> y=sc.parallelize(("anu","prakash","rthamy")).map(lambda x:(x,1))
>>> y.collect()
[('anu', 1), ('prakash', 1), ('rthamy', 1)]
>>> x.join(y).collect()
[('prakash', (1, 1))]
>>> 

>>> x.leftOuterJoin(y).collect()
[('bhanu', (1, None)), ('prakash', (1, 1)), ('reddy', (1, None))]
>>> 
>>> 
>>> x.rightOuterJoin(y).collect()
[('anu', (None, 1)), ('prakash', (1, 1)), ('rthamy', (None, 1))]
>>> 

## Wide (shuffle) Transformations:

### groupByKey & reduceByKey

>>> data = ([("tv",1000),("phone",2000),("tv",3000)])
>>> a=sc.parallelize(data)
>>> a.groupByKey().mapValues(len).collect()
[('phone', 1), ('tv', 2)]
>>> 


>>> b=a.reduceByKey(lambda a,b: a+b)
>>> for element in b.collect():
...     print(element)
... 
('phone', 2000)
('tv', 4000)
>>> 

### soryByKey

>>> rdd=a.sortByKey(True)
>>> rdd.collect()
[('phone', 2000), ('tv', 1000), ('tv', 3000)]
>>> 


### aggregateByKey
- It always take 3 arguments as input
- 0 + combiner argument + reducer argument



# Actions:

Count:

>>> words = sc.parallelize(["hi","a","b"])
>>> words.count()
3

Reduce:

>>> from operator import add
>>> sc.parallelize([1,2,3]).reduce(add)
6
>>> 

First:

>>> a=sc.parallelize(["bhanu","prakash"])
>>> a.first()
'bhanu'
>>> 

Take & takeSample:

>>> a=sc.parallelize(["bhanu","prakash"])
>>> a.take(2)
['bhanu', 'prakash']
>>> 

>>> a.takeSample(True,1)
['bhanu']
>>> 

countByKey - this is action com transformation

>>> a.map(lambda k: (k,1)).countByKey().items()
dict_items([('bhanu', 1), ('prakash', 1)])
>>> 

saveAs (double press tab to see options)









