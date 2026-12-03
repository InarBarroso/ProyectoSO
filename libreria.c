#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <signal.h>
#include <sys/wait.h>
#include <stdbool.h>
#include <mqueue.h>
#include <string.h>
#include <sys/shm.h>
#include <sys/mman.h>
#include <errno.h>
#include <fcntl.h> // para que funcione O_Creatquie...7
#include <time.h>

#define COLA "/cola_mostrador_deposito"
#define MEMORIA "/memoria_biblioteca"
#define TAM_TEXTO 256

pid_t pid_mostrador, pid_deposito;

//creamos semaforos para sincronizar los hilos
sem_t  sem_extraccion, sem_registro;
//semaforo entre procesos en memoria compartida: el hilo Registro (Deposito)
//avisa al Mostrador de que el prestamo esta registrado

//semaforo que usaremos para gestionar el Mutual Exclusion de la memoria compartida
typedef struct {
    sem_t mutex_shm;   // inicial 1
    sem_t aviso;       // inicial 0
} sems_t;

sems_t *sems;

// SEÑALES
void tratamiento_aviso(int sig) {
    //Leemos de la memoria compartida el ejemplar que ha dejado el Deposito
    sem_wait(&sems->mutex_shm); // Entramos en sección crítica
    int shm_fd = shm_open(MEMORIA, O_RDONLY, 0666);
    void* ptr = mmap(0, TAM_TEXTO, PROT_READ, MAP_SHARED, shm_fd, 0);
    printf("[Proceso Mostrador] Ejemplar leído de la memoria compartida: %s\n", (char *)ptr);
    close(shm_fd);
    munmap(ptr, TAM_TEXTO);
    sem_post(&sems->mutex_shm); // Salimos de sección crítica

    printf("[Proceso Mostrador] Ejemplar listo. Entregándolo al usuario...\n");
    sem_post(&sems->aviso); // Señal para que el Mostrador continúe
    signal(sig, tratamiento_aviso);
}

void fin_mostrador(int sig) {
    printf("[Proceso Mostrador] Recibida la señal %d. Termino.\n", sig);
    exit(0);
}

void fin_deposito(int sig) {
    printf("[Proceso Depósito] Recibida la señal %d. Termino.\n", sig);
    sem_destroy(&sem_extraccion);
    sem_destroy(&sem_registro);
    exit(0);
}

void fin_padre(int sig) {
    printf("[Proceso Padre] Recibida la señal %d. Espero a mis hijos...\n", sig);
    signal(sig, fin_padre);
}
int tiempo_aleatorio(int min, int max) {
    return rand() % (max - min + 1) + min;
}

void* busqueda(void* arg) {
    printf("[Hilo Búsqueda] Comienzo mi ejecución...\n");

    printf("[Hilo Búsqueda] Buscando ejemplar %s...\n", (char *)arg);
    sleep(tiempo_aleatorio(1, 3));
    printf("[Hilo Búsqueda] Ejemplar %s localizado. Enviando a extracción...\n", (char *)arg);

    // Señal para que el hilo de extracción comience
    sem_post(&sem_extraccion); 

    return NULL;

}

void* extraccion(void* arg) {
    // Espera a que el hilo de búsqueda termine
    sem_wait(&sem_extraccion); 
    printf("[Hilo Extracción] Comienzo mi ejecución...\n");

    printf("[Hilo Extracción] Extrayendo ejemplar %s de la estantería...\n", (char *)arg);
    sleep(tiempo_aleatorio(2, 4));
    printf("[Hilo Extracción] Ejemplar %s extraído. Enviando a registro...\n", (char *)arg);
    // Señal para que el hilo de registro comience

    sem_post(&sem_registro);

    return NULL;
}

void* registro(void* arg) {
    // Espera a que el hilo de extracción termine
    sem_wait(&sem_registro);

    printf("[Hilo Registro] Comienzo mi ejecución...\n");

    printf("[Hilo Registro] Registrando préstamo del ejemplar %s...\n", (char *)arg);
    sleep(tiempo_aleatorio(1, 2));
    printf("[Registro] Préstamo del ejemplar %s registrado. Notificando al mostrador...\n", (char *)arg);

   

    return NULL;
}

int main(int argc, char* argv[]) {

    srand(time(NULL));

    if (argc < 2 || strlen(argv[1]) >= TAM_TEXTO) {
    printf("Introduce un nombre de ejemplar válido.\n");
    exit(1);
    }

    // Creacion de la cola para que se comunique mostrador con deposito
    struct mq_attr attr;
    attr.mq_flags = 0;
    attr.mq_maxmsg = 10;
    attr.mq_msgsize = TAM_TEXTO;
    attr.mq_curmsgs = 0;
    mqd_t cola_mostrador_deposito = mq_open(COLA, O_RDWR | O_CREAT, 0666, &attr);

    if (cola_mostrador_deposito == (mqd_t)-1) {
        perror("mq_open");
        exit(1);
    }

    // Creacion del semaforo en memoria compartida (antes del fork para que
    // Moador y Deposito usen el mismo semaforo)str
    sems = mmap(NULL, sizeof(sems_t), PROT_READ | PROT_WRITE,
            MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (sems == MAP_FAILED) {
        perror("mmap");
        exit(1);
    }
    sem_init(&sems->mutex_shm, 1, 1);
    sem_init(&sems->aviso, 1, 0);
  

    pid_mostrador = fork();

    if (pid_mostrador != 0) {
        pid_deposito = fork();
        if (pid_deposito != 0) {
            /* Proceso padre */
            signal(SIGINT, fin_padre);

            printf("[Proceso Padre] Esperando a que terminen mis hijos...\n");

            // Esperar a los dos hijos, terminen en el orden que terminen
            bool mostrador_terminado = false, deposito_terminado = false;
            int estado;
            pid_t pid_terminado;

            while (!mostrador_terminado || !deposito_terminado) {
                pid_terminado = wait(&estado);
                if (pid_terminado == pid_mostrador)
                    mostrador_terminado = true;
                else if (pid_terminado == pid_deposito)
                    deposito_terminado = true;
            }

            //Eliminamos la cola cuando el proceso padre ha terminado
            mq_close(cola_mostrador_deposito);
            mq_unlink(COLA);

            //Eliminamos la memoria compartida
            shm_unlink(MEMORIA);

            //Destruimos el semaforo compartido y liberamos la memoria compartida
            sem_destroy(&sems->mutex_shm);
            sem_destroy(&sems->aviso);
            munmap(sems, sizeof(sems_t));
            printf("[Proceso Padre] Ejecución finalizada.\n");
        } else {
            /* Proceso Depósito */
            signal(SIGINT, fin_deposito);
            printf("[Proceso Depósito] Comienzo mi ejecución...\n");
            
            //inicializamos semaforos para sincronizar los hilos
                sem_init(&sem_extraccion, 0, 0);
                sem_init(&sem_registro, 0, 0);
            
            while(1) {
            //Recibir mensaje desde la cola
                char buff[TAM_TEXTO + 1];
                ssize_t mensajeRecibido = mq_receive(cola_mostrador_deposito,buff, TAM_TEXTO, NULL);
                
                if (mensajeRecibido == -1) {
                    perror("mq_receive");
                    continue;
                }

                buff[mensajeRecibido] = '\0'; // Aseguramos que el string esté terminado en null


                //Creacion de los 3 hilos
                //Variables que almacenaran los ID de los hilos
                pthread_t tid_busqueda;
                pthread_t tid_extraccion;
                pthread_t tid_registro;

                //Variables que almacenaran los atributos de los hilos
                // pthread_attr_t attr_busqueda;
                // pthread_attr_t attr_extraccion;
                // pthread_attr_t attr_registro;

                //Inicializamos los atributos de default de los hilos
                // pthread_attr_init(&attr_busqueda);
                // pthread_attr_init(&attr_extraccion);
                // pthread_attr_init(&attr_registro);

                //Inicializamos los hilos
                pthread_create(&tid_busqueda, NULL, busqueda, buff);
                pthread_create(&tid_extraccion, NULL, extraccion, buff);
                pthread_create(&tid_registro, NULL, registro, buff);

                //Esperar a que terminen los hilos, DUDA ¿Hay que esperar en paralelo?

                pthread_join(tid_busqueda, NULL);
                pthread_join(tid_extraccion, NULL);
                pthread_join(tid_registro, NULL);

                //Escribimos en la memoria compartida el ejemplar que se ha prestado
                sem_wait(&sems->mutex_shm); // Entramos en sección crítica
                int shm_fd = shm_open(MEMORIA, O_CREAT | O_RDWR, 0666); // creamos la memoria compartida
                ftruncate(shm_fd, TAM_TEXTO); // ajustamos el tamaño de la memoria compartida
                void* ptr = mmap(0, TAM_TEXTO, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0); // mapeamos la memoria compartida
                sprintf((char *)ptr, TAM_TEXTO, "%s", buff); // escribimos en la memoria compartida
                close(shm_fd); // cerramos el descriptor de archivo
                munmap(ptr, TAM_TEXTO); // desmapeamos la memoria compartida
                sem_post(&sems->mutex_shm); // Salimos de sección crítica

                kill(pid_mostrador, SIGUSR1); // Enviamos señal al proceso Mostrador para que lea de la memoria compartida

            }

            //Cerramos la cola cuando termine el proceso
            mq_close(cola_mostrador_deposito); 
        }
    } else {
        /* Proceso Mostrador */
        signal(SIGINT, fin_mostrador);
        signal(SIGUSR1, tratamiento_aviso);
        printf("[Proceso Mostrador] Comienzo mi ejecución...\n");
        int num_solicitud = 0;

        while (1) {

            sleep(tiempo_aleatorio(3, 8));
            printf("[Proceso Mostrador] Recibida solicitud de préstamo nº %d. Enviando al depósito...\n", num_solicitud);
            // Enviar solicitud al depósito mediante cola
            if (mq_send(cola_mostrador_deposito, argv[1], strlen(argv[1])+1,0) == -1) {
                perror("mq_send"); //si da error
            }
            else{
                // Esperamos a que el Deposito notifique que el prestamo esta registrado
                // (si la señal SIGUSR1 interrumpe la espera, volvemos a esperar)
                while (sem_wait(&sems->aviso) == -1 && errno == EINTR);
                printf("[Proceso Mostrador] Préstamo nº %d completado.\n", num_solicitud);
            }
            
            num_solicitud++;
            

        }
        //Cerramos la cola cuando termine el proceso
        mq_close(cola_mostrador_deposito); 
    }

    exit(0);
}