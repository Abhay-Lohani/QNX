#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>

// Fake APIs so it runs on normal Linux 
#ifndef USE_REAL_APIS
int get_external_data(char *buffer, int sz) {
    int idle = rand() % 30;
    if (idle == 0) {
        usleep(1500);
        return 0;
    }

    int n = (rand() % 1024) + 50;
    if (n > sz) n = sz;

    for(int i = 0; i < n; i++) {
        buffer[i] = 'A' + (rand() % 26);
    }

    usleep(2000);
    return n;
}

void process_data(char *buffer, int size) {
    printf("reader: got %d bytes, first=%c\n", size, buffer[0]);
    usleep(3000);
}
#endif

//TODO Define global data structures to be used

typedef struct packet {
    int len;
    char *data;
    struct packet *next;
} packet_t;

typedef struct {
    packet_t *head;
    packet_t *tail;
    int count;
    pthread_mutex_t lock;
    pthread_cond_t cond;
} queue_t;

static queue_t q = {
    .head=NULL, .tail=NULL, .count=0,
    .lock=PTHREAD_MUTEX_INITIALIZER,
    .cond=PTHREAD_COND_INITIALIZER
};

// Only one writer should access the "device"
static pthread_mutex_t dev_lock = PTHREAD_MUTEX_INITIALIZER;


/* this helper method just : put into queue */
static void queue_push(packet_t *p) {
    pthread_mutex_lock(&q.lock);

    if (q.count == 0) {
        q.head = q.tail = p;
    } else {
        q.tail->next = p;
        q.tail = p;
    }

    q.count++;
    pthread_cond_signal(&q.cond);
    pthread_mutex_unlock(&q.lock);
}

/* and this one just: take from queue */
static packet_t *queue_pop() {
    pthread_mutex_lock(&q.lock);

    while (q.count == 0) {
        pthread_cond_wait(&q.cond, &q.lock);
    }

    packet_t *p = q.head;
    q.head = p->next;
    if (!q.head) q.tail = NULL;

    q.count--;
    pthread_mutex_unlock(&q.lock);

    return p;
}


/**
 * This thread is responsible for pulling data off of the shared data 
 * area and processing it using the process_data() API.
 */
void *reader_thread(void *arg) {
	//TODO: Define set-up required
	(void)arg;

	while(1) {
		//TODO: Define data extraction (queue) and processing 
		packet_t *pkt = queue_pop();
        process_data(pkt->data, pkt->len);
        free(pkt->data);
        free(pkt);
	}
	
	return NULL;
}


/**
 * This thread is responsible for pulling data from a device using
 * the get_external_data() API and placing it into a shared area
 * for later processing by one of the reader threads.
 */
void *writer_thread(void *arg) {
	//TODO: Define set-up required
	(void)arg;

    char *tmp = malloc(4096);
    if (!tmp) {
        perror("writer malloc");
        return NULL;
    }

	while(1) {
		//TODO: Define data extraction (device) and storage 
        pthread_mutex_lock(&dev_lock);
        int n = get_external_data(tmp, 4096);
        pthread_mutex_unlock(&dev_lock);

        if (n <= 0) {
            usleep(1000);
            continue;
        }

        packet_t *pkt = malloc(sizeof(packet_t));
        if (!pkt) continue;

        pkt->data = malloc(n);
        if (!pkt->data) {
            free(pkt);
            continue;
        }

        memcpy(pkt->data, tmp, n);
        pkt->len = n;
        pkt->next = NULL;

        queue_push(pkt);
	}
	
    free(tmp);
	return NULL;
}


#define M 10
#define N 20

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;
    srand(time(NULL));

    pthread_t r[N];
    pthread_t w[M];

    int i;

    for (i = 0; i < N; i++) {
        if (pthread_create(&r[i], NULL, reader_thread, NULL) != 0) {
            perror("reader thread create");
        }
    }

    for (i = 0; i < M; i++) {
        if (pthread_create(&w[i], NULL, writer_thread, NULL) != 0) {
            perror("writer thread create");
        }
    }

   
    for (i = 0; i < N; i++) pthread_join(r[i], NULL);
    for (i = 0; i < M; i++) pthread_join(w[i], NULL);

    return 0;
}

