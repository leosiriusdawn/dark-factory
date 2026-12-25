// fx <addrs-file> <out-file> <prog> args... : record which functions (entry addresses) a run enters, once each.
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <errno.h>
#include <sys/ptrace.h>
#include <sys/wait.h>
#include <sys/user.h>
#include <sys/personality.h>
typedef unsigned long u; static u*A;static unsigned char*O,*D;static long n;
static long find(u x){long l=0,h=n-1;while(l<=h){long m=(l+h)/2;if(A[m]==x)return m;if(A[m]<x)l=m+1;else h=m-1;}return -1;}
int main(int c,char**v){FILE*f=fopen(v[1],"r");long cap=1<<20;A=malloc(cap*8);u x;while(fscanf(f,"%lx",&x)==1)A[n++]=x;fclose(f);O=calloc(n,1);D=calloc(n,1);
 pid_t p=fork();if(!p){ptrace(PTRACE_TRACEME,0,0,0);execv(v[3],v+3);_exit(127);}
 int st;waitpid(p,&st,0);if(!WIFSTOPPED(st))return 125;
 ptrace(PTRACE_SETOPTIONS,p,0,PTRACE_O_TRACECLONE|PTRACE_O_EXITKILL);
 char b[600];u base=0;snprintf(b,99,"/proc/%d/maps",p);f=fopen(b,"r");char rp[512];ssize_t rl=0;{char q[64];snprintf(q,64,"/proc/%d/exe",p);rl=readlink(q,rp,511);rp[rl>0?rl:0]=0;}
 while(fgets(b,600,f)){u s,e,off;char pr[8];if(sscanf(b,"%lx-%lx %7s %lx",&s,&e,pr,&off)==4&&strstr(b,rp)&&off==0){base=s;break;}}fclose(f);
 snprintf(b,99,"/proc/%d/mem",p);int m=open(b,O_RDWR);u lo=A[0],hi=A[n-1]+1,len=hi-lo;unsigned char*T=malloc(len);
 u got=0;while(got<len){ssize_t r=pread(m,T+got,len-got,base+lo+got);if(r<=0)return 124;got+=r;}
 for(long i=0;i<n;i++){O[i]=T[A[i]-lo];}for(long i=0;i<n;i++)T[A[i]-lo]=0xcc;
 got=0;while(got<len){ssize_t r=pwrite(m,T+got,len-got,base+lo+got);if(r<=0)return 123;got+=r;}
 ptrace(PTRACE_CONT,p,0,0);int rc=126;long hits=0;
 for(;;){pid_t t=waitpid(-1,&st,__WALL);if(t<0)break;
  if(WIFEXITED(st)||WIFSIGNALED(st)){if(t==p){rc=WIFEXITED(st)?WEXITSTATUS(st):128+WTERMSIG(st);break;}continue;}
  int s=WSTOPSIG(st),sig=0;
  if(s==SIGTRAP&&(st>>16)==0){struct user_regs_struct r;ptrace(PTRACE_GETREGS,t,0,&r);long i=find(r.rip-1-base);
    if(i>=0){if(!D[i]){D[i]=1;hits++;pwrite(m,&O[i],1,base+A[i]);}r.rip--;ptrace(PTRACE_SETREGS,t,0,&r);}else sig=SIGTRAP;}
  else if(s==SIGTRAP||s==SIGSTOP)sig=0; else sig=s;
  ptrace(PTRACE_CONT,t,0,sig);}
 f=fopen(v[2],"w");for(long i=0;i<n;i++)if(D[i])fprintf(f,"%lx\n",A[i]);fclose(f);return rc;}
