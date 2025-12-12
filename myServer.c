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
#include <pthread.h>
#include <errno.h>
#include <dirent.h>
#include <signal.h>

extern Message message;
extern P_Message p_message;
extern Message duplicate;
extern char header[HED_LEN];

int check_array(int array[100][6],int port);
int delete_client(int array[100][6],int port);
int find_slot(int array[100][6]);
int find_client(int array[100][6],int port);
P_Message get_message(char *pkg, char *header);
void convert_to_string(char *pack, Message a);
void *wait_500_ms(void *arg);
void *wait_timeout_server(void *arg);
int find_a_null();
void convertToBit(char* pBuffer, size_t length);
void closeFunc(int c);

void save_backup(int find,int seq,int size);

struct sockaddr_in serv_addr,cli_addr;
int udpfd;
char pack[MAXPACK];
int check_client[10][6]; //0 id client,1 seq attesa,2 seq da inviare,3 valore del timeout,4 timeout On, 5 timeout flag
int cumulative;
int modified;
char **backup_data;
int num_send;
clock_t sendClock,receiveClock;
int msec;
int continueAction;

struct backup_sequence{
	int id_client;
	int sequence;
	int size;
	struct backup_sequence *next;
};

struct info_thread_server {
	//posto nell'array di backup
	int backup_p;
	//numero di sequenza
	int seq;
	//numero di sequenza atteso
	int expected;
	//tipo di dato
	int type;
	//posizione nell'array del client
	int pos_check_client;
	//duplicato
	int duplicate;
};

struct backup_sequence *list_of_backup[100];
char list_of_file[1000];

int main(){
	int nready;
	fd_set ready_set,current_set;
	socklen_t socklen;
	char buffer[1024];
	ssize_t n;
	int ret;
	
	DIR *dir;
	struct dirent *ent;
	
	//array dei client
	for(int i=0;i<10;i++){
		for(int j=0;j<6;j++){
			check_client[i][j]=-1;
		}
	}
	
	for(int i=0;i<100;i++){
		list_of_backup[i]=NULL;
	}
	
	backup_data=malloc(10*sizeof(char *));
	
	for(int i=0;i<10;i++){
		backup_data[i]=malloc(MAX_LENGTH * sizeof(char));
	}
	
	for(int i=0;i<10;i++){
		strcpy(backup_data[i],"");
	}
	
	time_t t;
	srand((unsigned)time(&t));
	
	strcpy(list_of_file,"");
	
	int client_len=sizeof(cli_addr);
	
	bzero(&serv_addr, sizeof(serv_addr));
	serv_addr.sin_family=AF_INET;
	serv_addr.sin_addr.s_addr = htonl(INADDR_ANY); 
	serv_addr.sin_port = htons(SRV_PORT);
	
	//creazione socket UDP
	if((udpfd = socket(AF_INET, SOCK_DGRAM, 0))<0){
		printf("\nErrore creazione socket");
		fflush(stdout);
		return -1;
	}
	
	//bind della socket
	bind(udpfd, (struct sockaddr*)&serv_addr, sizeof(serv_addr));
	
	FD_ZERO(&current_set);
	FD_SET(udpfd,&current_set);
	
	//valori per timer	
	int msec = 0, trigger = 500;
	clock_t before;
  	clock_t difference;
  	
  	continueAction=1;
  	
  	signal(SIGINT,closeFunc);
	while(continueAction){
		
		int type;
		pthread_t thread_timeout;
		
		printf("\n\n\n----------Sono in ascolto---------");
		fflush(stdout);
		ready_set=current_set;
		
		//select del descrittore
		nready = select(FD_SETSIZE+1, &ready_set, NULL, NULL, NULL);
		fflush(stdout);
		
		recvfrom(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, &client_len);
		
		p_message = get_message(pack, header);
		
		if(continueAction){
		printf("\n\nPACCHETTO RICEVUTO!!\nInfo pacchetto\n  --Porta: %d\n  --Numero di sequenza: %d\n  --Size: %d\n  --Ack: %d\n  --Comando: ",p_message->source_port,
		p_message->seq,p_message->len,p_message->ack); 
		fflush(stdout);
		type=p_message->type;
		if(p_message->ack==0){
			switch(type){
			case 1:
				printf("Put");
				fflush(stdout);
				break;
			case 2:
				printf("Get");
				fflush(stdout);
				break;
			case 3:
				printf("List");
				fflush(stdout);
				break;
			case 4:
				printf("Close");
				fflush(stdout);
				break;
			}
		}
		}
		//richiesta di connessione
		if(p_message->syn && check_array(check_client,p_message->source_port)==0){
			printf("Synchronize");
			fflush(stdout);
			message.destination_port = p_message->source_port;
			message.source_port = SRV_PORT;
			message.syn = 1;
			message.ack = 1;
			message.expected_seq = p_message->seq + 1;
			message.seq = (short)(rand() % 10000) + 1;
				
			convert_to_string(pack, message);
				
			if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
				printf("\nErrore sendto server 1");
				perror("Error printed");
				fflush(stdout);
				return -1;
			}
			printf("\n\nInvio a SYN/ACK packet ");
			fflush(stdout);
			//aspetto l'ack
			recvfrom(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, &client_len);
			
			p_message = get_message(pack, header);
			if (p_message->ack && p_message->expected_seq == message.seq + 1){
				printf("\nConnessione a tre vie completata!!!!!!");
				fflush(stdout);
			}
			ret=find_slot(check_client);
			check_client[ret][0]=p_message->source_port;
			check_client[ret][1]=0;
			check_client[ret][2]=0;
			check_client[ret][3]=1000;
			check_client[ret][4]=0;
			check_client[ret][5]=1;
		
			
			struct backup_sequence *newList=malloc(sizeof(struct backup_sequence));
			newList->id_client=p_message->source_port;
			newList->sequence=0;
			newList->size=0;
			newList->next=NULL;
			list_of_backup[ret]=newList;
		}
		
		//arriva una richiesta di connessione da una porta gia occupata
		else if(p_message->syn && check_array(check_client,p_message->source_port)){
			message.error=1;
			convert_to_string(pack, message);
			if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
				printf("\nErrore sendto server 1");
				perror("Error printed");
				fflush(stdout);
				return -1;
			}
		}
		
		//arriva un pacchetto da un client gia connesso
		else if(check_array(check_client,p_message->source_port)==1 && p_message->syn==0 && p_message->fin!=1 && p_message->ack != 1){
			int size;
			if(p_message->dup==1){
				message.dup = 1;
			}
			else{
				message.dup = 0;
			}
			
			struct info_thread_server *info=malloc(sizeof(struct info_thread_server));
			int find=find_client(check_client,p_message->source_port);
			
			save_backup(find,p_message->seq,p_message->len);
			
			message.destination_port = p_message->source_port;
			message.source_port = SRV_PORT;
			message.syn = 0;
			message.ack = 1;
			message.fin=0;
			
			int backup_pos=find_a_null(backup_data);
    			
			//arriva il pacchetto atteso
			if(p_message->seq == check_client[find][1]){
				//put
				if(p_message->type==1){
					FILE *fp;
					char file_path[100]="ServerFolder/";
					strcat(file_path,p_message->file_name);
					fp=fopen(file_path,"wb");
					if(strstr(p_message->file_name,".jpg") != NULL || strstr(p_message->file_name,".jpeg") != NULL || strstr(p_message->file_name,".JPG")!= NULL){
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
						//fputs(p_message->data,input);
						fflush(input);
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
       					printf("\n\nFile salvato correttamente");
       					fflush(stdout);
					}
					else{
						fputs(p_message->data,fp);
						fflush(fp);
					}
					message.type=1;
					size=1;
				}
				//get
				else if(p_message->type==2){
					printf("\n p_messsage- file name vale: %s",p_message->file_name);
					fflush(stdout);
					FILE *fp;
					char file_path[100]="ServerFolder/";
					char *message_data;
					strcat(file_path,p_message->file_name);
					fp=fopen(file_path,"r");
					if(fp==NULL){
						printf("\nIl file non esiste!\n");
						fflush(stdout);
						strcpy(message.data,"\nIl file richiesto non esiste");
						message.type=-1; //errore
					}
					else{
						fseek(fp,0,SEEK_END);
						size_t file_size=ftell(fp);
						fseek(fp,0,SEEK_SET);
						message_data=malloc(50000*sizeof(char));
						if(fread(message_data,file_size,1,fp)<=0){
							printf("unable to copy file into buffer\n");
							exit(1);
						}
						if(strstr(p_message->file_name,".jpg") != NULL || strstr(p_message->file_name,".jpeg") != NULL || strstr(p_message->file_name,".JPG")!= NULL){
							convertToBit(message_data,file_size);
							fp=fopen("convert.txt","rb");
							fseek(fp,0,SEEK_END);
							size_t file_size=ftell(fp);
							fseek(fp,0,SEEK_SET);
							if(fread(message_data,file_size,1,fp)<=0){
								printf("unable to copy file into buffer\n");
								exit(1);
							}
						}
						strcpy(message.data,message_data);
						free(message_data);
						message.type=2;
						
						remove("convert.txt");
						printf("\n\nInvio file completato");
						fflush(stdout);
					}
					strcpy(backup_data[backup_pos],message.data);
					size=strlen(message.data);
				}
				//list
				else if(p_message->type==3){
					if ((dir = opendir ("ServerFolder/")) != NULL) {
						while ((ent = readdir (dir)) != NULL) {
							if(strcmp(ent->d_name,".")!=0 && strcmp(ent->d_name,"..")!=0){
								strncat(list_of_file,ent->d_name,strlen(ent->d_name));
								strncat(list_of_file,"\n",2);
							}
						}
						free(ent);
						closedir (dir);
						strcpy(message.data,list_of_file);
						strcpy(list_of_file,"");
					} 
					else {
						perror ("");
						return EXIT_FAILURE;
					}
					message.type=3;
					strcpy(backup_data[backup_pos],message.data);
					size=strlen(message.data);
				}
				
				check_client[find][1] += p_message->len;
				printf("\n\n ---Wait 500ms---");
				fflush(stdout);
				before = clock();
				int flag=1;
				
				//aspetto 500 ms
				if(modified==0){//se non è stato riempito un gap
					pthread_t thread_500ms;
					do {
						if(flag==1){
							flag=0;
							pthread_create(&thread_500ms,NULL,wait_500_ms,NULL);
						}
  						difference = clock() - before;
  						msec = difference * 1000 / CLOCKS_PER_SEC;
  						if(cumulative==1){
  							break;
  						}
					} while ( msec < trigger );
				pthread_cancel(thread_500ms);
				}
				check_client[find][2] += size;
									
				message.expected_seq = p_message->seq + p_message->len;
				message.seq = check_client[find][2];
				
				printf("\n\nINVIO DEL PACCHETTO DI RISPOSTA");
				fflush(stdout);
				printf("\nInfo pacchetto\n  --Porta: %d\n  --Numero di sequenza: %d\n  --Size: %d\n  --Ack: %d",message.destination_port,message.seq,size,message.ack);
				fflush(stdout);
					
				convert_to_string(pack, message);
				
				int error=(short)(rand() % 100);
				if(error > PROB_ERROR){
					if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
						printf("\nErrore sendto server");
						fflush(stdout);
						return -1;
					}
				}
				
				printf("\nProbabilita di errore vale: %d",error);
				fflush(stdout);
				
				//informazioni per il thread di timeout
				info->backup_p=backup_pos;
				info->seq=message.seq;
				info->expected=message.expected_seq;
				info->type=message.type;
				info->pos_check_client=find;
				info->duplicate=message.dup;
				
				if(check_client[find][4]==0){
					num_send=message.seq;
  					sendClock=clock();
  					printf("\n\nAvvio il timer");
  					fflush(stdout);
  					check_client[find][5]=1;
  					pthread_create(&thread_timeout,NULL,wait_timeout_server,(void *)info);
  				}
			}
			
			//arriva un pacchetto con numero di sequenza maggiore di quello atteso
			else if(p_message->seq > check_client[find][1]){
			
				printf("\nArriva un pacchetto con numero di sequenza piu grande");
				fflush(stdout);
				
				if(p_message->type==1){
					
					FILE *fp;
					char file_path[100]="ServerFolder/";
					strcat(file_path,p_message->file_name);
					fp=fopen(file_path,"w+");
					fputs(p_message->data,fp);
					fflush(fp);
					message.type=1;
					size=1;
				}
				//get
				else if(p_message->type==2){
					FILE *fp;
					char file_path[100]="ServerFolder/";
					char *message_data;
					strcat(file_path,p_message->data);
					fp=fopen(file_path,"r");
					if(fp==NULL)
					{
						printf("\nIl file non esiste!\n");
						fflush(stdout);
						strcpy(message.data,"\nIl file richiesto non esiste");
						message.type=-1; //errore
					}
					else{
						fseek(fp,0,SEEK_END);
						size_t file_size=ftell(fp);
						fseek(fp,0,SEEK_SET);
						message_data=malloc(file_size*sizeof(char));
						if(fread(message_data,file_size,1,fp)<=0){
							printf("unable to copy file into buffer\n");
							exit(1);
						}
						strcpy(message.data,message_data);
						free(message_data);
						message.type=2;
					}
					strcpy(backup_data[backup_pos],message.data);
					size=strlen(message.data);
				}
				//list
				else if(p_message->type==3){
					if ((dir = opendir ("ServerFolder/")) != NULL) {
						while ((ent = readdir (dir)) != NULL) {
							if(strcmp(ent->d_name,".")!=0 && strcmp(ent->d_name,"..")!=0){
								strncat(list_of_file,ent->d_name,strlen(ent->d_name));
								strncat(list_of_file,"\n",2);
							}
						}
						free(ent);
						closedir (dir);
						strcpy(message.data,list_of_file);
						strcpy(list_of_file,"");
					} 
					else {
						perror ("");
						return EXIT_FAILURE;
					}
					message.type=3;
					strcpy(backup_data[backup_pos],message.data);
					size=strlen(message.data);
				}
				
				check_client[find][2] += size;
								
				message.expected_seq = check_client[find][1];
				message.seq = check_client[find][2];
				
				printf("\n\nINVIO DEL PACCHETTO DI RISPOSTA");
				fflush(stdout);
				printf("\nInfo pacchetto\n--Porta: %d\n--Numero di sequenza: %d\n--Size: %d\n--Ack: %d",message.destination_port,message.seq,size,message.ack);
				fflush(stdout);
							
				convert_to_string(pack, message);
				
				if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
					printf("\nErrore sendto server");
					fflush(stdout);
					return -1;
				}
			}
			
			//arriva un pacchetto che era già arrivato precedentemente
			else if(p_message->seq < check_client[find][1]){
				printf("\nArriva un pacchetto gia arrivato precedentemente");
				fflush(stdout);
			}

		}
		
		//arriva una richiesta di chiusura 
		else if(check_array(check_client,p_message->source_port)==1 && p_message->syn==0 && p_message->fin==1 && p_message->ack != 1){
			int find=find_client(check_client,p_message->source_port);
			
			printf("\n\nE' arrivata una richiesta di close\n\n");
			fflush(stdout);
			
			message.destination_port = p_message->source_port;
			message.source_port = SRV_PORT;
			message.fin=1;
			message.syn = 0;
			message.ack = 1;
			message.expected_seq = p_message->seq + 1;
			
			check_client[find][2]++;
			message.seq = check_client[find][2];
			
			convert_to_string(pack, message);
			
			if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
				printf("\nErrore sendto server");
				fflush(stdout);
				return -1;
			}
			
			message.destination_port = p_message->source_port;
			message.source_port = SRV_PORT;
			message.fin=1;
			message.syn = 0;
			message.type=4;
			message.ack = 0;
			message.seq++;
			
			check_client[find][2]++;
			message.seq = check_client[find][2];
			
			convert_to_string(pack, message);
			
			if (sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, client_len)<0){
				printf("\nErrore sendto server");
				fflush(stdout);
				return -1;
			}
			
			recvfrom(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, &client_len);
			
			p_message = get_message(pack, header);
			if(p_message->expected_seq==check_client[find][2]+1){

				delete_client(check_client,p_message->source_port);
				printf("\nChiusura con il client sulla porta %d effettuata. \n\n",p_message->source_port);
				fflush(stdout);
			}
		}
		
		else if(p_message->ack == 1 && continueAction){
			printf("Risposta");
			fflush(stdout);
			int find=find_client(check_client,p_message->source_port);
			if(p_message->expected_seq == num_send +1){
				check_client[find][4]=0;
				check_client[find][5]=0;
				check_client[find][3]=p_message->timeout_val;
		
				printf("\n\nIl valore del timeout ora e: %d",check_client[find][3]);
				fflush(stdout);
			}
			check_client[find][1] ++ ;
			if(p_message->expected_seq >= check_client[find][2]){
				check_client[find][2]=p_message->expected_seq;
			}
		}
		int find=find_client(check_client,p_message->source_port);
		if(continueAction){
			printf("\n\n--Numero di sequenza che mi aspetto dal client sulla porta %d : %d",p_message->source_port,check_client[find][1]);
			fflush(stdout);
		}
	}
}

//ritorna 1 se trova l'identificatore nell'array,0 altrimenti
int check_array(int array[100][6],int port){
	int ret;
	for(int i=0;i<100;i++){
		if(array[i][0]==port){
			ret=1;
			return ret;
		}
	}
	ret=0;
	return ret;
}

int delete_client(int array[100][6],int port){
	int pos;
	for(int i=0;i<100;i++){
		if(array[i][0]==port){
			pos=i;
			break;
		}
	}
	for(int i=0;i<6;i++){
		array[pos][i]=-1;
	}
}

int find_client(int array[100][6],int port){
	for(int i=0;i<100;i++){
		if(array[i][0]==port){
			return i;
		}
	}
	return 0;
}

int find_slot(int array[100][6]){
	for(int i=0;i<100;i++){
		if(array[i][0]==-1){
			return i;
		}
	}
}
void save_backup(int find,int seq,int size){

	modified=0;
	
	struct backup_sequence *current_list;
	current_list=list_of_backup[find];
	do{
		if(current_list->sequence + current_list->size == seq){
			current_list->sequence=seq;
			current_list->size=size;
			return;
		}
		if(current_list->next!=NULL){
			current_list=current_list->next;
		}
		
	}while(current_list->next != NULL);
	
	struct backup_sequence *newList=malloc(sizeof(struct backup_sequence));
	newList->id_client=check_client[find][0];
	newList->sequence=seq;
	newList->size=size;
	newList->next=NULL;
	
	current_list->next=newList;
	
	current_list=list_of_backup[find];
	struct backup_sequence *nextList=current_list->next;
	
	//ordinamento crescente lista
	while(nextList!=NULL){
		if(nextList->sequence < current_list->sequence){
			int temp,temp2;
			temp=nextList->sequence;
			temp2=nextList->size;
			nextList->sequence=current_list->sequence;
			nextList->size=current_list->size;
			current_list->sequence=temp;
			current_list->size=temp2;
		}
		current_list=nextList;
		nextList=nextList->next;
	}
	
	current_list=list_of_backup[find];
	nextList=current_list->next;
	
	int count=0;
	//se viene completato un gap
	while(current_list->sequence+current_list->size == nextList -> sequence && nextList != NULL){
		count++;
		modified=1;
		current_list=nextList;
		nextList=nextList->next;
	}
	if(count!=0){
		list_of_backup[find]=current_list;
		check_client[find][1]=current_list->sequence+current_list->size;
	}
	
}

P_Message get_message(char *pkg, char *header){
	memcpy(header, pkg, HED_LEN);
	return (P_Message)header;
}

void convert_to_string(char *pack, Message a){
	memcpy(pack, &a, sizeof(a));
}

void *wait_500_ms(void *arg){
	int find;
	int cli_len=sizeof(cli_addr);
	cumulative=0;
	
	recvfrom(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, &cli_len);
	p_message = get_message(pack, header);
	
	find=find_client(check_client,p_message->source_port);
	
	if(p_message->seq==check_client[find][1]){
		check_client[find][1] = p_message->seq + p_message->len;
	}
	
	save_backup(find,p_message->seq,p_message->len);
	
	printf("\n Get a packet from port %d ",p_message->source_port); 
	fflush(stdout);
	
	if(p_message->seq==check_client[find][1] && p_message->ack == 0 ){
		cumulative=1;
	}
}

void *wait_timeout_server(void *arg){
	pthread_t t_send;
	
	struct info_thread_server *info=(struct info_thread_server *)arg;
	int find=info->pos_check_client;
	int seq=info->seq;
	int expected=info->expected;
	int backup_posto=info->backup_p;
	int type=info->type;
	int dup=info->duplicate;
	
	check_client[find][4]=1;
	
	msec=0;
	
	do{
  		msec = (clock()-sendClock) * 1000 / CLOCKS_PER_SEC;
	}while(msec<check_client[find][3] && check_client[find][5]==1);
	
	if(check_client[find][5]==1){
		duplicate.seq=seq;
		strcpy(duplicate.data,backup_data[backup_posto]);
    		duplicate.type=type;
    		duplicate.expected_seq=expected;
    		duplicate.ack=1;
    		duplicate.syn=0;
    		duplicate.fin=0;
    		if(dup==1){
    			duplicate.dup=1;
    		}
    		else{
    			duplicate.dup=0;
    		}
    			
    		convert_to_string(pack,duplicate);
    		
    		printf("\n\nInvio del duplicato dopo %d millisecondi con numero di sequenza: %d",msec,seq);
  		fflush(stdout);	
  		
    		if(sendto(udpfd, pack, MAXPACK, 0, (struct sockaddr*)&cli_addr, sizeof(cli_addr)) < 0 ){
  			printf("\nErrore terzo sendto client");
  			fflush(stdout);
  			pthread_exit(0) ;
  		}
  		
  		
  		check_client[find][4]=0;
  		strcpy(backup_data[backup_posto],"");
	}
	else{
		check_client[find][5]=1;
		check_client[find][4]=0;
		strcpy(backup_data[backup_posto],"");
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
void convertToBit(char* pBuffer, size_t length){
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
void closeFunc(int c){
	close(udpfd);
	continueAction=0;
}
