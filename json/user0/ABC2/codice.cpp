#include <iostream>
#include <string.h>
#include <stdio.h>
using namespace std;

#define MiB 1<<20
 
int main() {
    int num, sum = 0;

    for(volatile int i = 0; i < 1000; i++)
        for(volatile int j = 0; j < 1000; j++);

    char* arr = new char[115*MiB];
    memset(arr, '0', 115*MiB);
    
    while (cin >> num) {
        sum += num;
    }
    
    if(sum == 0)
        sum = -1;
    //   for(volatile int i = 0; i < 10000; i++)
    //     for(volatile int j = 0; j < 10000; j++);

    cout <<  sum << endl;
    
        
    
    
    

    return 0;
}