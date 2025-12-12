#include "myTCP.h"
#include <arpa/inet.h> 
#include <netinet/in.h> 
#include <stdio.h> 
#include <stdlib.h> 
#include <strings.h> 
#include <string.h>
#include <sys/socket.h> 
#include <sys/types.h> 
#include <unistd.h>
#include <time.h>
#include <pthread.h>
#include <errno.h>
#include <sys/sem.h>

extern Message message;
extern P_Message p_message;
extern Message duplicate;


extern char header[HED_LEN];
int sockfd;
struct sockaddr_in serv_addr,cli_addr;
int client_port;
int counter; //byte in trasmissione
char pack[MAXPACK];
int receive_sem;
int active_sem[50];
int duplicate_sem;
int num_sem;
int duplicate_ack;//numero di ack duplicati che ci arrivano
char **backup_data;
clock_t sendClock,receiveClock;
double sampleRTT,estimatedRTT,devRTT,timeoutTCP;
int timeoutFlag;
double msec;
int timeoutOn;

struct info_thread {
	//posto
	int p;
	//size
	int s;
	//posto nell'array di backup
	int backup_p;
	//nome file
	char file_name[50];
};

//interi per memorizzare il numero di sequenza attuale
int current_seq, current_ack;
int last_seq;

int find_a_zero();
int find_a_one();
int find_a_null();

//creare un thread dopo ogni sendto
void *wait_the_answer(void *arg);

//aspetto che la finestra si liberi
void *wait_for_window(void *arg);

//converte il contenuto di un ack in una stringa
void convert_to_string(char *pack, Message a);

//prende il contenuto del ack
P_Message get_message(char *package, char *header);

//aspetta il timeout e ri-invia il pacchetto se il timeout scade
void *wait_timeout(void *arg);
void *wait_timeout_list(void *arg);
void *wait_timeout_get(void *arg);

void convertToBit(char* pBuffer, size_t length);

/*Bisogna passare in entrata:
1-L'indirizzo IP del server
2-La porta del client*/

int main(int argc,char **argv){

	int byte_in_trasmission=0;
	int n,len;
	char buffer[1024];
	char mess[100];
	int serv_len=sizeof(serv_addr);
	fd_set ready_set,current_set;
	int nready;
	int posto;
	int backup_pos;
	int size;
	
	//////inizializzo i semafori
	if((receive_sem=semget(IPC_PRIVATE,50,IPC_CREAT|0666))==-1){
		printf("\Errore semget");
		fflush(stdout);
		exit(0);
	}	
	semctl(receive_sem,0,SETVAL,1);
	for(int k=1;k<50;k++){
		semctl(receive_sem,k,SETVAL,0);
	}
	
	for(int k=0;k<50;k++){
		active_sem[k]=0;
	}
	num_sem=0;
	//////////
	
	counter=0;
	
	client_port=atoi(argv[2]);
	
	pthread_t t_send;
	
	//inizializzazione timeout TCP
	timeoutTCP=1000;
	estimatedRTT=1000;
	devRTT=0;
	timeoutFlag=1;  
	timeoutOn=0;
	
	time_t t;
	srand((unsigned)time(&t));
	
	//creazione socket udp client
	if ((sockfd = socket(AF_INET, SOCK_DGRAM, 0)) < 0) {
		printf("\nErrore creazione socket client");
		exit(0);
	}
	
	//bind della socket
	bind(sockfd, (struct sockaddr*)&cli_addr, sizeof(cli_addr));
	
	/*if (setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO,&timeout,sizeof(timeout)) < 0) {
		perror("Error");
	}*/
	
	memset(&serv_addr,0,sizeof(serv_addr));
	
	//informazioni socket
	serv_addr.sin_family = AF_INET;
	serv_addr.sin_port = htons(SRV_PORT);
	if (inet_pton(AF_INET, argv[1], &serv_addr.sin_addr) <= 0) {
    		fprintf(stderr, "errore in inet_pton per %s\n", argv[1]);
    		exit(1);
    	}
    	
    	memset(&duplicate, 0, sizeof(duplicate));
    	
    	//settaggio del  syn
    	memset(&message, 0, sizeof(message));
    	message.source_port = atoi(argv[2]);
	message.destination_port = SRV_PORT;
	message.seq = (short)(rand() % 10000);
	message.syn = 1;
	
	convert_to_string(pack,message);
	
	
	
	//invio il syn
	if (sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr))<0){
		printf("\nErrore sendto");
		fflush(stdout);
		return -1;
	}
	printf("\n1) Invio richiesta di sincronizzazione");
	fflush(stdout);
	
	//aspettiamo il synack
	if (recvfrom(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, &serv_len)<0){
		printf("\nTimeout reached");
		fflush(stdout);
		return -1;
	}
	
	
	p_message=get_message(pack,header);
	
	if(p_message->error==1){
		printf("\nLa porta è gia occupata\n\n");
		fflush(stdout);
		return -1;
	}
	
	//controllo il synack
	if (p_message->syn && p_message->ack && p_message->expected_seq == message.seq + 1){
		printf("\n2) Ricevuto l'ack per la sincronizzazione dal server");
		fflush(stdout);
		
		message.source_port = atoi(argv[2]);
    		message.destination_port = SRV_PORT;
    		message.syn = 0;
    		message.ack = 1;
    		message.expected_seq = p_message->seq + 1;
    		message.seq = p_message->expected_seq;
    		
    		
  		convert_to_string(pack,message);
  		
  		printf("\n3) Invio ack di conferma");
  		fflush(stdout);
  		
  		if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  			printf("\nErrore secondo sendto client");
  			fflush(stdout);
  			return -1;
  		}
	}
	else{
		printf("\nNon ho ricevuto l'ack desiderato");
		fflush(stdout);
		return -1;
	}
	printf("\n\nHANDSHAKE A TRE VIE COMPLETATO!!");
	fflush(stdout);
	
	message.seq=0;
	message.expected_seq = 0;
	
	current_seq=0;
	current_ack=0;
	
	duplicate_ack=0;
	
	backup_data=malloc(10*sizeof(char *));
	
	for(int i=0;i<10;i++){
		backup_data[i]=malloc(MAX_LENGTH * sizeof(char));
	}
	
	for(int i=0;i<10;i++){
		strcpy(backup_data[i],"");
	}
	
	FD_ZERO(&current_set);
	FD_SET(sockfd,&current_set);
	int c;
	printf("\n\n\nCosa vuoi fare?\n1 - Put \n2 - Get \n3 - List \n4 - Close\nDigita il numero corrispondente all'azione da svolgere:");
	fflush(stdout);
	scanf("%d",&c);
    	while(1){
    		struct info_thread *info=malloc(sizeof(struct info_thread));
    		pthread_t wait_thread;
    		pthread_t thread_timeout;
    	
    		ready_set=current_set;
    		
    		message.seq=last_seq;
 		message.source_port=atoi(argv[2]);
 		message.destination_port = SRV_PORT;
    		message.syn = 0;
    		message.ack = 0;
    		message.dup=0;
    		
		
    		switch(c){
    		case 1:
    			message.type=1;
    			message.ack=0;
    			printf("\nQuale file vuoi uploadare?");
    			fflush(stdout);
    			scanf("\n%s",message.file_name);
    			
    			backup_pos=find_a_null(backup_data);
    			
    			FILE *fp;
			char file_path[100]="ClientFolder/";
			strcat(file_path,message.file_name);
			fp=fopen(file_path,"rb");
			if(fp==NULL){
				printf("\nIl file non esiste!\n");
				fflush(stdout);
				break;
			}
			else{
				fseek(fp,0,SEEK_END);
				size_t file_size=ftell(fp);
				fseek(fp,0,SEEK_SET);
				if(fread(message.data,file_size,1,fp)<=0){
					printf("unable to copy file into buffer\n");
					exit(1);
				}
				if(strstr(message.file_name,".jpg") != NULL || strstr(message.file_name,".jpeg") != NULL || strstr(message.file_name,".JPG")!= NULL){
					convertToBit(message.data,file_size);
					fp=fopen("convert.txt","rb");
					fseek(fp,0,SEEK_END);
					size_t file_size=ftell(fp);
					fseek(fp,0,SEEK_SET);
					if(fread(message.data,file_size,1,fp)<=0){
						printf("unable to copy file into buffer\n");
						exit(1);
					}
					remove("convert.txt");
				}
			}
			
			strcpy(backup_data[backup_pos],message.data);
			message.len=strlen(message.data);
    			
    			convert_to_string(pack,message);
    			size=message.len;
    			
    			//controlliamo se la finestra di trasmissione è abbastanza libera da contenere il pacchetto
    			if(counter+size>WINDOW){
				printf("\nLa finestra di trasmissione non puo contenere il pacchetto");
				fflush(stdout);
				pthread_create(&wait_thread,NULL,wait_for_window,(void *)&size);
				pthread_join(wait_thread,NULL);
    			}
    
    			int error=(short)(rand() % 100);
    			if(error > PROB_ERROR){
    				if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  					printf("\nErrore terzo sendto client");
  					fflush(stdout);
  					return -1;
    				}
    			}
    			
    			printf("\nINVIO PACCHETTO!!\nInfo pacchetto\n  --Sequenza: %d\n  --Size: %d\n  --Ack: %d",last_seq,size,message.ack);
    			fflush(stdout);
    			
    			printf("\n\nUpload file completato!");
			fflush(stdout);
			
			counter += size;
  			last_seq += size;
  			message.seq=last_seq;
  			
  			num_sem += 1;
  			posto=find_a_zero();
  			
  			active_sem[posto]=1;
  			
  			info->s=size;
  			info->p=posto;
  			info->backup_p=backup_pos;
  			strcpy(info->file_name,message.file_name);
  			
  			if(timeoutOn==0){
  				sendClock=clock();
  				pthread_create(&thread_timeout,NULL,wait_timeout,(void *)info);
  			}
  			
  			pthread_create(&t_send,NULL,wait_the_answer,(void *)info);
  			
			break;
			
		case 2:
    			message.type=2; //get
    			message.ack=0;
    			printf("\nChe file vuoi scaricare dal server?");
    			fflush(stdout);
    			scanf("%s",message.file_name);
    			
    			backup_pos=find_a_null(backup_data);
    			strcpy(backup_data[backup_pos],message.file_name);
    			message.len=strlen(message.file_name);
    			
    			convert_to_string(pack,message);
    			
    			size=message.len;
    			
    			//controlliamo se la finestra di trasmissione è abbastanza libera da contenere il pacchetto
    			if(counter+size>WINDOW){
				printf("\nLa finestra di trasmissione non puo contenere il pacchetto");
				fflush(stdout);
				pthread_create(&wait_thread,NULL,wait_for_window,(void *)&size);
				pthread_join(wait_thread,NULL);
    			}
    			
    			printf("\n\nINVIO PACCHETTO!!\nInfo pacchetto\n  --Sequenza: %d\n  --Size: %d\n  --Ack: %d",last_seq,size,message.ack);
    			fflush(stdout);
    			
    			int error2=(short)(rand() % 100);
    			if(error2 > PROB_ERROR){
    				if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  					printf("\nErrore terzo sendto client");
  					fflush(stdout);
  					return -1;
    				}
    			}
			
			counter += size;
  			last_seq += size;
  			message.seq=last_seq;
  			
  			num_sem += 1;
  			posto=find_a_zero();
  			
  			active_sem[posto]=1;
  			
  			info->s=size;
  			info->p=posto;
  			info->backup_p=backup_pos;
  			
  			if(timeoutOn==0){
  				sendClock=clock();
  				pthread_create(&thread_timeout,NULL,wait_timeout_get,(void *)info);
  			}
  			
  			pthread_create(&t_send,NULL,wait_the_answer,(void *)info);
  			
			break;
		case 3:
    			message.type=3; //list
    			message.ack=0;
    			message.len=1;
    			convert_to_string(pack,message);
    			
    			size=1;
    			
    			//controlliamo se la finestra di trasmissione è abbastanza libera da contenere il pacchetto
    			if(counter+size>WINDOW){
				printf("\nLa finestra di trasmissione non puo contenere il pacchetto");
				fflush(stdout);
				pthread_create(&wait_thread,NULL,wait_for_window,(void *)&size);
				pthread_join(wait_thread,NULL);
    			}
    			
    			printf("\n\nINVIO PACCHETTO!!\nInfo pacchetto\n  --Sequenza: %d\n  --Size: %d\n  --Ack: %d",last_seq,size,message.ack);
    			fflush(stdout);
    			
    			int error3=(short)(rand() % 100);
    			if(error3 > PROB_ERROR){
    				if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  					printf("\nErrore terzo sendto client");
  					fflush(stdout);
  					return -1;
    				}
    			}
    			
			
			counter += size;
  			last_seq += size;
  			message.seq=last_seq;
  			
  			num_sem += 1;
  			posto=find_a_zero();
  			
  			active_sem[posto]=1;
  			
  			info->s=size;
  			
  			if(timeoutOn==0){
  				sendClock=clock();
  				printf("\n\nAvvio il timer");
				fflush(stdout);
  				pthread_create(&thread_timeout,NULL,wait_timeout_list,NULL);
  			}
  			
  			pthread_create(&t_send,NULL,wait_the_answer,(void *)info);
  			
  			
			break;
		
		case 4:
			printf("\ninizio chiusura");
			fflush(stdout);
			
			message.type=4;
    			message.fin=1;
    			message.ack=0;
    			message.syn=0;
    			size=1;
    			
    			convert_to_string(pack,message);
    			
    			if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  				printf("\nErrore terzo sendto client");
  				fflush(stdout);
  				return -1;
  			}
  			
    			recvfrom(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, &serv_len);
			p_message=get_message(pack,header);
			
			if(p_message->expected_seq == message.seq + 1 && p_message->fin){
				printf("\nHo ricevuto l'ack per la chiusura della connessione");
				fflush(stdout);
			}
			
			recvfrom(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, &serv_len);
			p_message=get_message(pack,header);
			
			if(p_message->fin==1){
				message.expected_seq=p_message->seq+1;
				convert_to_string(pack,message);
				printf("\nmessage.expected seq vale %d", message.expected_seq);
				fflush(stdout);
				sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr));
				close(sockfd);
				return 0;
			}
		}
		scanf("%d",&c);
	}
	close(sockfd);
    	return 0;
}

void *wait_the_answer(void *arg){
	pthread_t t_send;
	struct info_thread *info=(struct info_thread*)arg;
	
	int serv_size=sizeof(serv_addr);
	
	int posto=info->p;
	int size=info->s;
	int backup_posto=info->backup_p;
	
	struct sembuf oper;
	//gestione semaforo
  	oper.sem_num=posto;
  	oper.sem_op=-1;
  	oper.sem_flg=0;
  	
  	if(semop(receive_sem,&oper,1)==-1 && errno != EINTR){
  		printf("\nErrore semop");
  		fflush(stdout);
  		pthread_exit(0) ;
  	}

	if(recvfrom(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr,&serv_size)<0){
  		printf("\nIl timeout e scaduto");
  		fflush(stdout);
  	}
  	//printf("\nHo ricevuto l'ack per il controllo invio stringa");
	//fflush(stdout);
			
	p_message=get_message(pack,header);
	
	printf("\n\nPACCHETTO RICEVUTO!!\nInfo pacchetto\n  --Sequenza: %d\n  --Ack: %d\n  --Sequenza attesa: %d\n  --Size: %d",p_message->seq,p_message->ack,p_message->expected_seq,p_message->len);
	fflush(stdout);
	
	if(p_message->ack && p_message->expected_seq > current_seq){
		timeoutFlag=0;
		timeoutOn=0;
		
		if(p_message->dup!=1){
			//calcolo del timeout
			receiveClock=clock();
			
			sampleRTT=(receiveClock-sendClock)*1000/ CLOCKS_PER_SEC; //calcolo del sampleRTT in ms
			estimatedRTT= (1-0.125)*estimatedRTT + 0.125*sampleRTT;
			devRTT=(1-0.25)*devRTT + 0.25*abs(sampleRTT - estimatedRTT);
			timeoutTCP=estimatedRTT + 4*devRTT;
			
			printf("\n\nIl TIMEOUT ora vale: %lf",timeoutTCP);
			fflush(stdout);
		}
		
		//printf("\nInvio completato");
		//fflush(stdout);
		
		current_seq=p_message->expected_seq;
		current_ack=p_message->seq;
		
		if(p_message->type==3){
			printf("\n\nLista file del server: \n%s",p_message->data);
			fflush(stdout);
		}
		
		else if(p_message->type==2){
			FILE *fp;
			char file_path[100]="ClientFolder/";
			strcat(file_path,backup_data[backup_posto]);
			fp=fopen(file_path,"wb");
			
			//Se il file richiesto è un'immagine
			if(strstr(backup_data[backup_posto],".jpg") != NULL || strstr(backup_data[backup_posto],".jpeg") != NULL || strstr(backup_data[backup_posto],".JPG")!= NULL){
				FILE *input;
				int data_size=strlen(p_message->data);
				int c=0;
				input=fopen("convert2.txt","wb");
				char current_bit;
				while(c<data_size){
					current_bit=p_message->data[c];	
					fwrite(&current_bit,sizeof(char),1,input);
					fflush(input);
					fwrite("\n",sizeof(char),1,input);
					fflush(input);
					c++;
				}
				unsigned char index = 0, byte = 0;
				char line[32]; 
				fclose(input);
				input=fopen("convert2.txt","r");
				int count=0;
				while (fgets(line, sizeof(line), input)){
					if (line[0] == '1')
						byte = (unsigned char)(byte | (1 << index));
					if (++index == 8){
						fwrite(&byte, 1, 1, fp);
						fflush(fp);
        					index = 0;
       					byte = 0;
       					count++;
       				}
       			}
       			remove("convert2.txt");
       			printf("\n\nFile salvato correttamente!");
       			fflush(stdout);
			}
			else{
				fputs(p_message->data,fp);
				fflush(fp);
			}
			strcpy(backup_data[backup_posto],"");
		}
		else if(p_message->type==-1){
			printf("\n%s",p_message->data);
			fflush(stdout);
		}
		else{
			strcpy(backup_data[backup_posto],"");
		}
		
		message.source_port=client_port;
 		message.destination_port = SRV_PORT;
    		message.syn = 0;
    		message.ack = 1;
    		message.len=1;
    		message.seq = last_seq ;
    		message.expected_seq=p_message->seq+1;
    		message.timeout_val=timeoutTCP;
    		
    		printf("\n\nINVIO ACK DI CONFERMA!!\nInfo pacchetto\n  --Sequenza: %d\n  --Size: %d\n  --Ack: %d",message.seq,message.len,message.ack);
    		fflush(stdout);
    		
    		convert_to_string(pack,message);
  		
  		if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  			printf("\nErrore secondo sendto client");
  			fflush(stdout);
  			pthread_exit(0) ;
  		}
  		
  		last_seq++;
		current_seq++;
		
  		printf("\n\n\n--------------------------------------\nCosa vuoi fare?\n1 - Put \n2 - Get \n3 - List \n4 - Close\nDigita il numero corrispondente all'azione da svolgere:");
		fflush(stdout);
	}
	
	else if(p_message->expected_seq == current_seq && current_seq!=0){
		duplicate_ack++;
		if(duplicate_ack == 3){
			printf("\nRitrasmettere il primo pacchetto");
			fflush(stdout);
			
			//setto il messaggio duplicato
			duplicate.seq=current_seq;
			strcpy(duplicate.data,backup_data[backup_posto]);
			duplicate.source_port=p_message->destination_port;
 			duplicate.destination_port = SRV_PORT;
    			duplicate.syn = 0;
    			duplicate.ack = 0;
    			duplicate.type=1;
    			duplicate.len=size;
    			
    			convert_to_string(pack,duplicate);
    			
    			if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  				printf("\nErrore terzo sendto client");
  				fflush(stdout);
  				pthread_exit(0) ;
  			}
  			
  			num_sem += 1;
  			posto=find_a_zero();
  			active_sem[posto]=1;
		}
	}
	//riduco i byte in trasmissione
  	counter -= size;
  	
  	active_sem[posto]=0;
  	num_sem -= 1;
  	
  	if(num_sem==0){
  		oper.sem_num=0;
  		oper.sem_op=1;
  		oper.sem_flg=0;
  		if(semop(receive_sem,&oper,1)==-1 && errno != EINTR){
  			printf("\nErrore semop");
  			fflush(stdout);
  			pthread_exit(0)  ;
  		}
  	}
  	else{
  		posto=find_a_one();
  		oper.sem_num=posto;
  		oper.sem_op=-1;
  		oper.sem_flg=0;
  		if(semop(receive_sem,&oper,1)==-1 && errno != EINTR){
  			printf("\nErrore semop");
  			fflush(stdout);
  			pthread_exit(0)  ;
  		}
  	}
}

void *wait_for_window(void *arg){
	long size=(long)arg;
	printf("\nDevo aspettare per trasmettere %ld byte",size);
	while(1){
		if(counter+size<WINDOW){
			pthread_exit(NULL);
		}
	}
}

void *wait_timeout(void *arg){
	timeoutFlag=1;
	timeoutOn=1;
	pthread_t t_send;
	
	struct info_thread *info=(struct info_thread *)arg;
	
	int posto=info->p;
	int size=info->s;
	int backup_posto=info->backup_p;
	char *file_name=malloc(50*sizeof(char));
	strcpy(file_name,info->file_name);
	
	msec=0;
	
	do{
  		msec = (clock()-sendClock) * 1000 / CLOCKS_PER_SEC;
	}while(msec<timeoutTCP && timeoutFlag==1);
	
	if(timeoutFlag==1){
		duplicate.seq=current_seq;
		strcpy(duplicate.data,backup_data[backup_posto]);
		strcpy(duplicate.file_name,file_name);
		duplicate.source_port=client_port;
 		duplicate.destination_port = SRV_PORT;
   		duplicate.syn = 0;
    		duplicate.ack = 0;
    		duplicate.type=1;
    		duplicate.dup=1;
    		duplicate.len=size;
    			
    		convert_to_string(pack,duplicate);
    			
    		if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  			printf("\nErrore terzo sendto client");
  			fflush(stdout);
  			pthread_exit(0) ;
  		}
  		
  		printf("\n\nTIMER SCADUTO!!\nInvio del duplicato");
  		fflush(stdout);
  		timeoutOn=0;
  		
	}
	else{
		timeoutFlag=1;
		timeoutOn=0;
	}
}

void *wait_timeout_get(void *arg){
	timeoutFlag=1;
	timeoutOn=1;
	pthread_t t_send;
	
	struct info_thread *info=(struct info_thread *)arg;
	
	int posto=info->p;
	int size=info->s;
	int backup_posto=info->backup_p;
	
	msec=0;
	
	do{
  		msec = (clock()-sendClock) * 1000 / CLOCKS_PER_SEC;
	}while(msec<timeoutTCP && timeoutFlag==1);
	
	if(timeoutFlag==1){
		duplicate.seq=current_seq;
		strcpy(duplicate.file_name,backup_data[backup_posto]);
		duplicate.source_port=client_port;
 		duplicate.destination_port = SRV_PORT;
   		duplicate.syn = 0;
    		duplicate.ack = 0;
    		duplicate.type=2;
    		duplicate.dup=1;
    		duplicate.len=size;
    			
    		convert_to_string(pack,duplicate);
    			
    		if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  			printf("\nErrore terzo sendto client");
  			fflush(stdout);
  			pthread_exit(0) ;
  		}
  		
  		printf("\n\nTIMER SCADUTO!!\nInvio del duplicato");
  		fflush(stdout);
  		timeoutOn=0;
  		
	}
	else{
		timeoutFlag=1;
		timeoutOn=0;
	}
}

void *wait_timeout_list(void *arg){
	timeoutFlag=1;
	timeoutOn=1;
	pthread_t t_send;
	
	msec=0;
	
	do{
  		msec = (clock()-sendClock) * 1000 / CLOCKS_PER_SEC;
	}while(msec<timeoutTCP && timeoutFlag==1);
	
	if(timeoutFlag==1){
		duplicate.seq=current_seq;
		duplicate.source_port=client_port;
 		duplicate.destination_port = SRV_PORT;
   		duplicate.syn = 0;
    		duplicate.ack = 0;
    		duplicate.type=3;
    		duplicate.dup=1;
    		duplicate.len=1;
    		
    		convert_to_string(pack,duplicate);
    			
    		if(sendto(sockfd, pack, MAXPACK, 0, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0 ){
  			printf("\nErrore terzo sendto client");
  			fflush(stdout);
  			pthread_exit(0) ;
  		}
  		
  		printf("\n\nTIMER SCADUTO!!\nInvio del duplicato");
  		fflush(stdout);
  		timeoutOn=0;
  		
	}
	else{
		timeoutFlag=1;
		timeoutOn=0;
	}
}


void convert_to_string(char *pack, Message a){
  memcpy(pack, &a, sizeof(a));
}

P_Message get_message(char *package, char *header){
  memcpy(header, package, HED_LEN);
  return (P_Message)header;
}


int find_a_zero(){
	int i;
	for(i=0;i<50;i++){
		if(active_sem[i]==0){
			return i;
		}
	}
}
int find_a_one(){
	int i;
	for(i=0;i<50;i++){
		if(active_sem[i]==1){
			return i;
		}
	}
}
int find_a_null(){
	int i;
	for(i=0;i<10;i++){
		if(strcmp(backup_data[i],"")==0){
			return i;
		}
	}
}
void convertToBit(char* pBuffer, size_t length)
{
    FILE* pOutput = fopen("convert.txt", "w");
    for (size_t i=0; i < length; ++i)
    {
        unsigned char byte = (unsigned char)pBuffer[i];
        for (int bitIndex=0; bitIndex < 8; ++bitIndex)
        {
            if ((byte & (1 << bitIndex)) != 0)
                fputs("1", pOutput);
            else
                fputs("0", pOutput);
        }
    }
    fclose(pOutput);
}
