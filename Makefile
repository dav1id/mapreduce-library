CFLAGS = -Wall -pthread

wordcount: threadpool.o mapreduce.o distwc.o
	gcc $(CFLAGS) threadpool.o mapreduce.o distwc.o -o wordcount

threadpool.o: threadpool.c threadpool.h
	gcc $(CFLAGS) -c threadpool.c -o threadpool.o

mapreduce.o: mapreduce.c mapreduce.h threadpool.h
	gcc $(CFLAGS) -c mapreduce.c -o mapreduce.o

distwc.o: distwc.c mapreduce.h
	gcc $(CFLAGS) -c distwc.c -o distwc.o

clean:
	rm -f *.o wordcount
