#include "../../utils/src/utils/hello.h"

extern t_list *lista_conexiones_cpu;
extern t_list *lista_conexiones_io;
extern t_list *lista_procesos;
extern int index_pid;
extern sem_t sem_hay_en_estado_new;
extern pthread_mutex_t mutex_lista_procesos;

typedef struct
{
	int conexion;
	int id;
} conexion_cpu;

typedef enum
{
    NEW,
    READY,
    EXEC,
    SUSP_READY,
    SUSP_BLOCK,
    BLOCK,
    EXIT
} t_estado_proc;

typedef struct
{
    int pid;
    char *path;
    int prioridad;
    t_estado_proc estado;
} t_proceso;

void *atender_cpu(void *arg);
void *atender_io(void *arg);
void esperar_conexiones(int server_fd);
void handshake(int pid0, int conexion);
