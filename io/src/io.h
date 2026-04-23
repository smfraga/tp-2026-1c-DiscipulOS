#include "../../utils/src/utils/hello.h"

typedef enum {
    STDIN,
    STDOUT,
    SLEEP
} tipo_io;

void handshake(int conexion);
tipo_io obtener_tipo_io(char* tipo_string);