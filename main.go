package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
)

func worker(ctx context.Context, id int, ch <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case val, ok := <-ch:
			if !ok {
				fmt.Printf("Воркер %d: канал закрыт, выходим\n", id)
				return
			}
			fmt.Printf("Воркер %d прочитал %d\n", id, val)
		case <-ctx.Done():
			fmt.Printf("Воркер %d завершает работу\n", id)
			return
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)

	var n int
	fmt.Println("Введите N (количество горутин-воркеров):")
	if _, err := fmt.Scan(&n); err != nil {
		log.Fatal(err)
	}

	ch := make(chan int, 100)

	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go worker(ctx, i, ch, &wg)
	}

	go func() {
		<-sigCh
		fmt.Println("\nполучен Ctrl+C, завершаем работу...")
		cancel()
	}()

	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			close(ch)
			wg.Wait()
			fmt.Println("Главная горутина завершена")
			return
		case ch <- i:
		}
	}
}
