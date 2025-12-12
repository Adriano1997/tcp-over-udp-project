#include <arpa/inet.h>

#define MAXPACK 55000
#define HED_LEN  55000
#define BUF_SIZE 10240
#define MAX_LENGTH 55000

#define WINDOW 100000  //valore finestra di trasmissione in byte
#define SRV_PORT 5109  //numero di porta del server
#define PROB_ERROR 80  //probabilità perdita pacchetto in %


typedef int boolean;

enum role{unknown, client, server};

#define TRUE  1
#define FALSE 0

/* tcp message structure */
typedef struct{
	short source_port;		// porta sorgente
	short destination_port;	// porta destinatario
	int   seq;		        // numero di sequenza
	int   expected_seq;		// numero di sequenza atteso
	int ack;				//bit per l'ack
	int dup;				//bit per identificare un duplicato
	int syn;				//bit per la sincronizzazione
	int fin;				//bit per la chiusura della connesione
	int timeout_val;		//valore del timeout
	int len;				//lunghezza del dato inviato
	int error;				//bit per identificare un errore
	int type;				//specifica il tipo di operazione
	char file_name[50];		//memorizza il nome del file da scaricare/inviare
	char data[50000];		// application data
	
}Message,*P_Message;


enum role myrole;		// My Role: Client or Server
struct sockaddr_in glb_srv;	// server socket address
struct sockaddr_in glb_cli;	// client socket address
char pkg[544];		// package
char header[HED_LEN];		// package header
Message message,duplicate;			// segment structure variable
P_Message p_message;			// pointer to a segment

