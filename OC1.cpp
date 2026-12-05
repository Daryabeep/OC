#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <stdbool.h>

typedef struct
{
    int event_id;
    char* complex_payload;
} EventData;

typedef struct
{
    pthread_mutex_t mutex;
    pthread_cond_t condition;
    int ready;
    EventData* data;
    int stopping;
} Monitor;

Monitor mon;
void monitor_init(Monitor* m)
{
    pthread_mutex_init(&m->mutex, NULL);
    pthread_cond_init(&m->condition, NULL);
    m->ready = 0;
    m->data = NULL;
    m->stopping = 0;
}
void monitor_destroy(Monitor* m)
{
    pthread_mutex_destroy(&m->mutex);
    pthread_cond_destroy(&m->condition);
}
void* producer_func(void* arg)
{
    int counter = 1;

    while (true)
    {
        sleep(1);

        pthread_mutex_lock(&mon.mutex);
        while (mon.ready == 1 && !mon.stopping)
        {
            pthread_cond_wait(&mon.condition, &mon.mutex);
        }

        if (mon.stopping)
        {
            pthread_mutex_unlock(&mon.mutex);
            break;
        }
        EventData* evt = (EventData*)malloc(sizeof(EventData));
        evt->event_id = counter++;
        evt->complex_payload = "Non-serializable object";

        mon.data = evt;
        mon.ready = 1;

        printf("поток-поставщик: событие #%d отправлено\n", evt->event_id);
        pthread_cond_signal(&mon.condition);
        pthread_mutex_unlock(&mon.mutex);
    }
    return NULL;
}
void* consumer_func(void* arg)
{
    while (true)
    {
        pthread_mutex_lock(&mon.mutex);

        while (mon.ready == 0 && !mon.stopping)
        {
            pthread_cond_wait(&mon.condition, &mon.mutex);
        }

        if (mon.stopping && mon.ready == 0)
        {
            pthread_mutex_unlock(&mon.mutex);
            break;
        }

        EventData* evt = mon.data;
        mon.data = NULL;

        mon.ready = 0;

        pthread_cond_signal(&mon.condition);
        pthread_mutex_unlock(&mon.mutex);

        printf("поток-потребитель: событие #%d получено (данные: %s)\n",
            evt->event_id, evt->complex_payload);

        free(evt);
    }
    return NULL;
}

int main()
{
    monitor_init(&mon);

    pthread_t prod_thread, cons_thread;
    pthread_create(&cons_thread, NULL, consumer_func, NULL);
    pthread_create(&prod_thread, NULL, producer_func, NULL);
    sleep(6);
    pthread_mutex_lock(&mon.mutex);
    mon.stopping = 1;
    pthread_cond_broadcast(&mon.condition);
    pthread_mutex_unlock(&mon.mutex);
    pthread_join(prod_thread, NULL);
    pthread_join(cons_thread, NULL);
    monitor_destroy(&mon);
    printf("Программа завершена\n");
    return 0;
}