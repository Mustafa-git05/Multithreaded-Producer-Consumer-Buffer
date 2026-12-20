#define _CRT_RAND_S
    #pragma GCC diagnostic ignored "-Wdeprecated-declarations" // To ignore all warnings, learnt this in cmp 220
    #include <unistd.h>     // Allows us to use functions such as sleep  and getpid()
    #include <stdio.h>      // input/output 
    #include <stdlib.h>     // Standard library allows us to use standard functions
    #include <time.h>
    #include <sys/time.h>  // defines struct timeval and gettimeofday()
    #include <string.h>     // Allows us to use string variable with all its functions
    #include <pthread.h>    // Posix library allows us to use threads and implement them
    #include <semaphore.h>  // Library that allows us to use semaphores with wait and signal

#ifndef _WIN32
    #include <sys/random.h>
    static int rand_s(unsigned int *value) {
        return getentropy(value, sizeof(*value));
    }
#endif



    #define NUM_PRODUCER_ITEMS 20  // Each producer thread will produce 20 items before exitting
    #define POISON_PILL -1 // Poison pill value is -1 whenever a consumer thread consumes a poison pill it will terminate and producers cannot produce negative numbers
typedef struct 
{
   FILE *logged_actions;//file including all producer/consumer actions with timestamps

    //Mutex and Semaphores:
    pthread_mutex_t mutex,mutex_p;         // Mutex used to ensure shared variables are only accessed by one thread and no race condition occur (mutual exclusion)
    pthread_mutex_t mutex_log;             // since we implemented a priority buffer and a normal buffer, a race condition might appear on the file when a priority action and a normal action are about to be logged
    // the empty and full semaphores will be used to ensure that no overflow or under flow occurs, by making the producer signal full and wait on empty while the consumer signal empty while waiting on full
    //ensuring that at anypoint if the buffer is empty/full the consumer will not result in an underflow and the producer wont result in an overflow
    sem_t empty,empty_p;    //signaled by consumer to let producers know there is empty index available
    sem_t full,full_p;    //signaled by producer to let consumers know that an item has been produced
    sem_t items;

    // Shared variables
    int *buffer;                   // Pointer to the shared buffer, will be allocated dynamically in runtime based on args passed by the user     
    int *priority_buffer;           // second buffer for urgent items
    int size_buffer;               // buffer size, inputted by user when executing program
    int total_items_to_generate;    // total items to produce by all producer threads, will be producer_count*20
    
    // indexes used by producer and consumer threads to produce and consume the item at that index
    int in;//points to the first available index where producer can produce
    int out;  //points to the first available index where consumer can consume

    int in_priority;//points to the first available index where producer can produce in priority buffer
    int out_priority;  //points to the first available index where consumer can consume in priority buffer


   

    //latency tracking
    double *enqueue_time_priority;  // enqueue timestamps for urgent buffer
    double *enqueue_time;             // Array that will hold enqueue times for items, used to calculate latency            
    double total_latency,total_latency_p;        // Total latency of the process

}SharedData;// this is the struct for all the shared data beteween threads, it will later be a variable in the ThreadData struct which adds the ids of the threads to the data of this struct in runtime

typedef struct 
{
    SharedData *data;
    int id;
}ThreadData;//The final struct to be passed into the threads, contains a pointer to the shared data, and the specific id of the thread

    double now() {// gets the current time in micro second accuracy
        struct timeval t;
        gettimeofday(&t, NULL);//gets the time in seconds
        return t.tv_sec + t.tv_usec / 1e6; // seconds with microsecond precision
    }
    
    //This function logs time for all events in the process and writes them to the file logged_events.txt
    int log_to_file(const char *entry,FILE *logged_actions, pthread_mutex_t *log_mutex) {//entry would be the prod/consumer action, and the buffer index they used
        if (!logged_actions) { // check if file is open
        fprintf(stderr, "Error: log file not opened.\n");
        return -1;
    }
        pthread_mutex_lock(log_mutex); //lock log_mutex to write to the file, to avoid multiple writes at the same time which makes a race condition.
        time_t log_time = time(NULL);            // get the current time
        char *log_time_str = ctime(&log_time);       // convert this time to a string with the date format e.g [Fri Oct 24 15:19:48 2025]
        log_time_str[strlen(log_time_str) - 1] = '\0'; // replace new line character with null

        fprintf(logged_actions, "[%s] %s\n", log_time_str, entry);  // Write the log message with the time to the logged_events.txt file
        fflush(logged_actions);                   // write the message immediatley to the file
        pthread_mutex_unlock(log_mutex);

        return 1;
    }



    


    // Consume a normal item (regular buffer)
    void consume(SharedData *data, int id,int cons_item) {

            //print the consumed object and log it in the file
            char file_entry_message[100]; // initialize cstring to be able to store message


            printf("[Consumer #%d] Consumed item: %d\n", id, cons_item);
            sprintf(file_entry_message, "Consumer #%d consumed item %d from index %d", id, cons_item, data->out);//write this message into cstring file_entry_message
            if(log_to_file(file_entry_message,data->logged_actions,&data->mutex_log)==-1){ //Logs to file and error checks at the same time
                printf("Failed to find file\n");
                exit(1); // exit if we failed to access the file 
            }

            //track latency on consumed object
            double dequeue_time = now(); //record deqeueu time with decimals
            double latency = dequeue_time - data->enqueue_time[data->out];       // compute latency by subtracting the time of enqueuing from the time the item got dequeued
            data->total_latency += latency;   //increments total latency by the latency of the current item consumption     

            //move to next index and release locks
            data->out = (data->out + 1) % data->size_buffer; // move to the next index in a circiular manner 

            pthread_mutex_unlock(&data->mutex); //unlock the mutex to allow other threads to access shared variables and shared buffer
            sem_post(&data->empty);             // signal empty spot in buffer so that producer thread can produce next item
            usleep(150000);               // sleep to simulate delay of consumption so output looks presentable
        }


    void consume_priority(SharedData *data, int id) {
                    pthread_mutex_lock(&data->mutex_p);  // Consumer locks mutex to access priority buffer and shared variables with no race conditions
                    // CONSUMED URGENT ITEM:
                    int cons_item = data->priority_buffer[data->out_priority]; // consume the urgent item from the priority buffer

                    // print the consumed urgent object and log it in the file
                    char file_entry_message_p[100]; // initialize cstring to be able to store message
                    printf("[Consumer #%d] Consumed URGENT item: %d\n", id, cons_item);
                    sprintf(file_entry_message_p, "Consumer #%d consumed URGENT item %d from priority index %d", id, cons_item, data->out_priority); // write this message into cstring file_entry_message

                    if (log_to_file(file_entry_message_p,data->logged_actions,&data->mutex_log) == -1) { // Logs to file and error checks at the same time
                        printf("Failed to find file\n");
                        exit(1); // exit if we failed to access the file 
                    }

                    // track latency on consumed urgent object
                    double dequeue_time = now(); // record dequeue time with decimals
                    double latency = dequeue_time - data->enqueue_time_priority[data->out_priority]; // compute latency by subtracting enqueue time from dequeue time
                    data->total_latency_p += latency; // increment total latency by the latency of this urgent item consumption

                    // move to next index and release locks
                    data->out_priority = (data->out_priority + 1) % data->size_buffer; // move to next index in circular manner 

                    pthread_mutex_unlock(&data->mutex_p); // unlock the mutex to allow other threads to access shared variables and buffers
                    sem_post(&data->empty_p); // signal an empty slot in buffer so producer can produce next item
                    usleep(150000); // simulate delay for output presentation
    }


    void consume_poison(SharedData *data, int id,int cons_item) {
        char file_entry_message[100]; // initialize cstring to be able to store message
        printf("[Consumer #%d] Consumed item: %d (POISON PILL)\n", id, cons_item);
        sprintf(file_entry_message, "Consumer #%d consumed item %d (POISON PILL) from index %d", id, cons_item, data->out);//write this message into cstring file_entry_message
        
        if(log_to_file(file_entry_message,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time
        printf("Failed to find file\n");
        exit(1);  // exit if we failed to access the file 
        }          

        data->out = (data->out + 1) % data->size_buffer; // move past the poison pill in a circular manner
        pthread_mutex_unlock(&data->mutex);// unlock the mutex to allow other threads to access shared variables and shared buffer
        sem_post(&data->empty); // signal empty spot in buffer so that main thread can produce next poison pill }
    }


// Runner function for consumer threads
    void *consumer(void *arg) { //rg is gonna be the ID of the consumer thread passed by the main
        ThreadData thread_data = *(ThreadData *)arg; //initialize the thread_data struct through passed argument so that we are able to extract data and id
        SharedData *data=thread_data.data; //initialize data as the data field of the passed struct
        int id=thread_data.id; //initialize id as the id field of the passed struct

        while (1) { 
  

            sem_wait(&data->items);
            if (sem_trywait(&data->full_p) == 0) { // this will check if the semaphore full_p is greater than 0, if it is it returns 0 and if statement is true meaning consumer has an available item ot consume in the priority buffer
                consume_priority(data, id);
                continue; // skip normal buffer logic since urgent item consumed
            }

            sem_wait(&data->full);             //Consumer waits for an available spot to consume in the buffer, if there is no items to consume (empty buffer) slot the consumer is blocked. (Blocking behaviour)
            pthread_mutex_lock(&data->mutex);  // Consumer locks mutex to access buffer and all shared variables with no race conditions

            int cons_item = data->buffer[data->out]; // consumer consumes an item


            // CONSUMED POSION PILL:

            if (cons_item == POISON_PILL) { //when a consumer consumes a poison pill it releases locks and exits allowing main to place the next poison pill
                consume_poison(data, id,cons_item);
                break;
            }
            // CONSUMED NORMAL ITEM:

            else{
                consume(data, id,cons_item);

            }
            
        }

        // final log indicating that this consumer finished
        printf("[Consumer #%d] Finished consuming.\n", id);
        char final_message[100];// initialize cstring to be able to store message
        sprintf(final_message, "Consumer #%d finished consuming.", id);//copy this message into final_message cstring
        if(log_to_file(final_message,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time
                printf("Failed to find file\n");
                exit(1); // exit if we failed to access the file 
            }

        pthread_exit(NULL); // Exit current thread
    }


    



// Produce a normal item (regular buffer)

    void produce(SharedData *data, int id, int prod_item) {
                // NON URGENT ITEM
                sem_wait(&data->empty);              //Producer waits for an empty spot in the buffer,if no empty slot the producer is blocked. (Blocking behaviour)
                pthread_mutex_lock(&data->mutex);   // Producer locks mutex to access buffer and all shared variables with no race conditions

                data->enqueue_time[data->in] = now(); // record enqueue time with decimals
                data->buffer[data->in] = prod_item;            //place produced item into the buffer
                printf("[Producer #%d] Produced item: %d\n", id, prod_item);// Prints produced item with the id of the thread

                
                char file_entry_message[100]; // initialize cstring to be able to store message
                sprintf(file_entry_message, "Producer #%d produced item %d at index %d", id, prod_item, data->in);//write this message into cstring file_entry_message
                if(log_to_file(file_entry_message,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time//Logs to file and error checks at the same time
                    printf("Failed to find file\n");
                    exit(1);//exits proccess if file not reachable
                }


                data->in = (data->in + 1) % data->size_buffer;  // move to the next index in circular manner

                pthread_mutex_unlock(&data->mutex); // unlock the mutex to allow other threads to access shared variables and shared buffer
                sem_post(&data->full);              // signal buffer is not empty
                sem_post(&data->items);
                usleep(150000);               // sleep to simulate delay of production so output looks presentable
            }


    void produce_priority(SharedData *data, int id, int prod_item) {
                sem_wait(&data->empty_p);              //Producer waits for an empty spot in the priority buffer, if no empty slot the producer is blocked. (Blocking behaviour)
                pthread_mutex_lock(&data->mutex_p);   // Producer locks mutex to access buffer and all shared variables with no race conditions

                // handle URGENT ITEM
                data->enqueue_time_priority[data->in_priority] = now(); // record enqueue time with decimals
                data->priority_buffer[data->in_priority] = prod_item;            //place produced item into the priority buffer
                printf("[Producer #%d] Produced an URGENT item: %d\n", id, prod_item);// Prints produced urgent item with the id of the thread

                
                char file_entry_message[100]; // initialize cstring to be able to store message
                sprintf(file_entry_message, "Producer #%d produced an URGENT item %d at priority index %d", id, prod_item, data->in_priority);//write this message into cstring file_entry_message
                if(log_to_file(file_entry_message,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time
                    printf("Failed to find file\n");
                    exit(1);//exits proccess if file not reachable
                }


                data->in_priority = (data->in_priority + 1) % data->size_buffer;  // move to the next index in circular manner
                        


                pthread_mutex_unlock(&data->mutex_p); // unlock the mutex to allow other threads to access shared variables and shared buffer
                sem_post(&data->full_p);              // signal buffer is not empty
                sem_post(&data->items);
                usleep(150000);               // sleep to simulate delay of production so output looks presentable
            }


    // Runner function for producer threads
    void *producer(void *arg) {//Arg is gonna be the ID of the producer thread passed by the main
        ThreadData thread_data = *(ThreadData *)arg; //initialize the thread_data struct through passed argument so that we are able to extract data and id
        SharedData *data=thread_data.data; //initialize data as the data field of the passed struct
        int id=thread_data.id; //initialize id as the id field of the passed struct

        unsigned int random_num;
        for (int i = 0; i < NUM_PRODUCER_ITEMS; i++) {
            rand_s(&random_num);//random_num is initialized with some radom number, used rand_s over rand() as rand_s gave random values across runs while rand() struggled to do that, problem likely due to mingw running on windows not allowing rand to be seeded on multithreaded programs
            int priority = random_num%4;  // creates a producer with prioirty of 1, 25% of the time 
            if (priority==2 || priority==3){// This enforces that normal items always have the priority of 0 and urgent items always have priority of 1
                priority=0;
            }
            rand_s(&random_num);//random_num is initialized with some random number
            int prod_item = random_num % 100; // Generate random prod_item
            

            if (priority == 1) {//if prioirity ==1 this producer has a priority item
                produce_priority(data, id, prod_item);//call priority produce function
                continue; // skip normal buffer logic

            }

            else{
                produce(data, id, prod_item);    // call normal produce function
            }


        }

        // Final log message after this thread producing 20 items
        printf("[Producer #%d] Finished and produced %d items.\n", id, NUM_PRODUCER_ITEMS);
        char final_message[100];// initialize cstring to be able to store message
        sprintf(final_message, "[Producer #%d] Finished and produced %d items.", id, NUM_PRODUCER_ITEMS);//copy this message into final_message cstring
        if(log_to_file(final_message,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time
                printf("Failed to find file\n");
                exit(1);
            }// write message to the file

        pthread_exit(NULL); // the current thread exits
    }

    





    int main(int argc, char *argv[]) {// argc keeps count of args inputted while argv holds the arguments inputted
        // validate number of arguments,  handle error otherwise

        if (argc != 4) {// argc has to be equal to 4 as there are 3 inputs 
            printf("Please make sure to enter three arguments in the following order: (producer_count) (consumer_count) (size_buffer)\n");
            exit(1);// Exits process since user entered wrong arguments
        }

        //note removed srand(time(NULL)) as program uses rand_s which depends on OS parameters rather than the current time

        // convert args to integers and assign them to their respective variables because initial values of arguments is in cstring
        SharedData *data = malloc(sizeof(SharedData)); // allocate dynamically

        data->total_latency = 0.0;      // Total latency is 0 initially since nothing has been produced or consumed
        data->total_latency_p = 0.0;    // Total latency for priority items is 0 initially since nothing has been produced or consumed
        data->in = 0;                    // Producer will start producing at buffer index 0
        data->out = 0;                   // Consumer will start consuming at buffer index 0
        data->in_priority = 0;           // Producer will start producing urgent items at priority buffer index 0
        data->out_priority = 0;          // Consumer will start consuming urgent items at priority buffer index 0


        
        int producer_count = atoi(argv[1]);// argv[1] represents number of producers
        int consumer_count = atoi(argv[2]);// argv[2] represents number of consumers
        data->size_buffer = atoi(argv[3]);// argv[3] represents buffer size

        if (producer_count <= 0 || consumer_count <= 0 || data->size_buffer <= 1) {// Edge Case checks
        //if producer count is less than or equal 0 => error
        //if consumer count is less than or equal 0 => error
        //if buffer size is less than or equal 0 => error

        printf("All input values must be positive integers, and buffer size must be greater than 1 please try again!\n");
        exit(1);//exit due to edge case error
        }

 

        data->total_items_to_generate = NUM_PRODUCER_ITEMS * producer_count;// the total number of items to generate is equal to the total number of producers by how much each one of them produces

        // Allocate memory for buffer and enqueue time
        data->enqueue_time = (double *)malloc(sizeof(double) * data->size_buffer);//dynamically allocate space for enqueue time, it will be the same size of the buffer
        data->buffer = (int *)malloc(sizeof(int) * data->size_buffer);// dynamically allocate space for the buffer depending on the inputted buffer size
        data->enqueue_time_priority = (double *)malloc(sizeof(double) * data->size_buffer);//dynamically allocate space for priority enqueue time, it will be the same size of the buffer
        data->priority_buffer = (int *)malloc(sizeof(int) * data->size_buffer);


        // Open the file for writing if any errors occur handle it and exit!
        data->logged_actions = fopen("logged_events.txt", "w");// we are opening file with name logged_events.txt and enabling write operations to it
        if (!data->logged_actions) {
            printf("Failed to find file\n");
            exit(1);//exits proccess if file not reachable
        }

        // Initialize our mutex  and semaphores with their respective default values

        if(pthread_mutex_init(&data->mutex, NULL)!=0){ // pthread.h function that is predifined and initializes our mutex with default value
            printf("Failed to create Mutex \n");
            exit(1);//exits proccess if a mutex failed to be created
        }

        if(pthread_mutex_init(&data->mutex_p, NULL)!=0){ // pthread.h function that is predifined and initializes our mutex with default value
            printf("Failed to create priority Mutex \n");
            exit(1);//exits proccess if a mutex failed to be created
        }

        if(pthread_mutex_init(&data->mutex_log, NULL)!=0){ // pthread.h function that is predifined and initializes our mutex with default value
            printf("Failed to create log Mutex \n");
            exit(1);//exits proccess if a mutex failed to be created
        }

        if(sem_init(&data->empty, 0, data->size_buffer)!=0){ //initialize empty semaphore with the size of the buffer as initially the whole buffer is empty,and to allow producers to start producing
            printf("Failed to create empty semaphore\n");
            exit(1);//exits proccess if a semaphore failed to be created
        }
        if(sem_init(&data->full, 0, 0)!=0){// initialize full semaphore with 0 as nothing has been produced initially
            printf("Failed to create full semaphore\n");
            exit(1);//exits proccess if a semaphore failed to be created
        } 
        
        if(sem_init(&data->empty_p, 0, data->size_buffer)!=0){ //initialize empty_p semaphore with the size of the buffer as initially the whole buffer is empty,and to allow producers to start producing
            printf("Failed to create empty priority semaphore\n");
            exit(1);//exits proccess if a semaphore failed to be created
        }
        if(sem_init(&data->full_p, 0, 0)!=0){// initialize full_p semaphore with 0 as nothing has been produced initially
            printf("Failed to create full priority semaphore\n");
            exit(1);//exits proccess if a semaphore failed to be created
        } 
        if(sem_init(&data->items, 0, 0)!=0){
            printf("Failed to create items semaphore\n");
            exit(1);
        }


        



        // Initalize all thread arrays to hold producer and consumer threds and be able to join them easily
        pthread_t producers[producer_count]; // initialize producer array with the producer count entered by the user used to join producer threads
        pthread_t consumers[consumer_count];// initialize consumer array with the consumer count entered by the user used to join consumer threads


        double start_time = now(); // record start time with decimals

        ThreadData producer_shared[producer_count];// array will hold all the ThreadData structs that are given to producers to later join them with producer_shared[i].id, and to hold the shared data pointer
        ThreadData consumer_shared[consumer_count];// array will hold all the ThreadData structs that are given to consumer to later join them with consumer_shared[i].id, and to hold the shared data pointer

        //for loop to create producer threads and assign their ids while passing it to them for printing purposes
        for (int i = 0; i < producer_count; i++) {
            producer_shared[i].data=data;
            producer_shared[i].id=i+1;

            if(pthread_create(&producers[i], NULL, producer, &producer_shared[i])!=0){
                printf("Failed to create producer thread\n");
                exit(1);//exits proccess if a producer thread failed to be created
            }
        }

        //for loop to create consumer threads and assign their ids while passing it to them for printing purposes
        for (int i = 0; i < consumer_count; i++) {
            consumer_shared[i].data=data;
            consumer_shared[i].id=i+1;

            if(pthread_create(&consumers[i], NULL, consumer, &consumer_shared[i])!=0){
                printf("Failed to create consumer thread\n");
                exit(1);//exits proccess if a consumer thread failed to be created
            }
        }

        //join ( wait ) all producer threads, once done main thread can start inserting poison pills Loop is finished when real_items_consumed = total_real_items for each producer
        for (int i = 0; i < producer_count; i++) {
            pthread_join(producers[i], NULL);
        }
        // Once producers finish, main thread inserts poison pills into the buffer for consumers to consume and exit
        for (int i = 0; i < consumer_count; i++) {
            sem_wait(&data->empty);// wait until there is an empty spot in the buffer in order to place a poison pill,if no empty slot the main is blocked. (Blocking behaviour)
            pthread_mutex_lock(&data->mutex);// main thread locks mutex to access buffer and all shared variables with no race conditions
            data->buffer[data->in] = POISON_PILL; // place the poison pill in the next available index
            data->in = (data->in + 1) % data->size_buffer;// move to the next index in circular manner
            pthread_mutex_unlock(&data->mutex);// unlock the mutex to allow other threads to access shared variables and shared buffer
            sem_post(&data->full);// signal buffer is not empty
            sem_post(&data->items);
        }

        //join ( wait ) all consumer threads, once done calculate all latencies and print them
        for (int i = 0; i < consumer_count; i++) {
            pthread_join(consumers[i], NULL);
        }

        double end_time = now(); // record end time with decimals

        //Time record
        //We divide by total items to generate ensuring only real items are taken into account when calculating mean. This means poison pills are not accounted for since they are not real items
        printf("Total runtime: %.6f seconds\n", end_time - start_time);// We are subtracting the process endtime from the start time and rounding it to 6 decimal places
        printf("Average item latency: %.6f seconds\n", (data->total_latency+data->total_latency_p) / data->total_items_to_generate);// average time needed for an item from production to consumption, for both priority and non priority items
        char summary[200]; // initialize cstring to be able to store message
        sprintf(summary, "Total runtime: %.6f seconds | Average latency: %.6f seconds", end_time - start_time, (data->total_latency+data->total_latency_p) / data->total_items_to_generate);//write this message into cstring file_entry_message 
        if(log_to_file(summary,data->logged_actions,&data->mutex_log)==-1){//Logs to file and error checks at the same time//Logs to file and error checks at the same time
                printf("Failed to find file\n");
                exit(1);//exits proccess if file not reachable
        }


// Cleanup Section to exit the process gracefully
        sem_destroy(&data->empty); //destroy the semaphore empty, in order to exit the process in a graceful manner 
        sem_destroy(&data->full); //destroy the semaphore full, in order to exit the process in a graceful manner 
        sem_destroy(&data->empty_p); //destroy the semaphore empty_p, in order to exit the process in a graceful manner 
        sem_destroy(&data->full_p); //destroy the semaphore full_p, in order to exit the process in a graceful manner 
        sem_destroy(&data->items);
        pthread_mutex_destroy(&data->mutex); //destroy the mutex created, in order to exit the process in a graceful and correct manner
        pthread_mutex_destroy(&data->mutex_p); //destroy the mutex_p created, in order to exit the process in a graceful and correct manner
        pthread_mutex_destroy(&data->mutex_log); //destroy the mutex_log created, in order to exit the process in a graceful and correct manner
        fclose(data->logged_actions); // close the file which we used to write to, in order to exit the process in a graceful manner
        free(data->buffer);// free the dynamically allocated space for the buffer to exit the process in a graceful and correct manner
        free(data->enqueue_time);//free up the enquee time saftley to clean our process upon terminattion gracefully
        free(data->priority_buffer);// free the dynamically allocated space for the priority_buffer to exit the process in a graceful and correct manner
        free(data->enqueue_time_priority);//free up the enquee time priority saftley to clean our process upon terminattion gracefully
        free(data);


    return 0;


}


