package main

import (
	"fmt"
	"log"
	"os/exec"
	"sync"
)

func main() {

	//Bash Command
	cmd := "echo"
	//Arguments to get passed to the command
	args := []string{"arg1", "arg2", "arg3"}

	//Common Channel for the goroutines
	tasks := make(chan *exec.Cmd, 64)

	//Spawning 4 goroutines
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			for cmd := range tasks {
				cmd.Run()
			}
			wg.Done()
		}()
	}

	//Generate Tasks
	for i := 0; i < 10; i++ {
		c2 := exec.Command(cmd, args...)
		tasks <- c2
		stdout2, err := c2.StdoutPipe()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s", stdout2)
		//Here I should somehow print the result of the latter command
	}
	close(tasks)

	// wait for the workers to finish
	wg.Wait()

	fmt.Println("Done")

}
