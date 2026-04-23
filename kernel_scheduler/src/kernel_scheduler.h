#include "../../utils/src/utils/hello.h"

t_list *lista_conexiones;
t_list *lista_procesos;
int index_pid;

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
