package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
)

// Generator генерирует последовательность чисел 1,2,3 и т.д. и
// отправляет их в канал ch. При этом после записи в канал для каждого числа
// вызывается функция fn. Она служит для подсчёта количества и суммы
// сгенерированных чисел.
func Generator(ctx context.Context, ch chan<- int64, fn func(int64)) {
	defer close(ch)
	var i int64 = 1
	for {
		select {
		case <-ctx.Done():
			return
		case ch <- i:
			fn(i)
			i++
		}
	}
}

// Worker читает число из канала in и пишет его в канал out.
func Worker(in <-chan int64, out chan<- int64) {
	// 2. Функция Worker
	defer close(out)
	for v := range in {
		out <- v
	}

}

func main() {
	chIn := make(chan int64)

	// 3. Создание контекста
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// для проверки будем считать количество и сумму отправленных чисел
	var inputSum int64   // сумма сгенерированных чисел
	var inputCount int64 // количество сгенерированных чисел

	// генерируем числа, считая параллельно их количество и сумму
	go Generator(ctx, chIn, func(i int64) {
		atomic.AddInt64(&inputSum, i)
		atomic.AddInt64(&inputCount, 1)
	})

	const NumOut = 5 // количество обрабатывающих горутин и каналов
	// outs — слайс каналов, куда будут записываться числа из chIn
	outs := make([]chan int64, NumOut)
	for i := 0; i < NumOut; i++ {
		// создаём каналы и для каждого из них вызываем горутину Worker
		outs[i] = make(chan int64)
		go Worker(chIn, outs[i])
	}

	// amounts — слайс, в который собирается статистика по горутинам
	amounts := make([]int64, NumOut)
	// chOut — канал, в который будут отправляться числа из горутин `outs[i]`
	chOut := make(chan int64, NumOut)

	var wg sync.WaitGroup

	// 4. Собираем числа из каналов outs

	for i := 0; i < NumOut; i++ {
		wg.Add(1)
		i := i
		go func(out chan int64, idx int) {
			defer wg.Done()
			for v := range out {
				atomic.AddInt64(&amounts[idx], 1)
				chOut <- v
			}
		}(outs[i], i)
	}
	go func() {
		// ждём завершения работы всех горутин для outs
		wg.Wait()
		// закрываем результирующий канал
		close(chOut)
	}()

	// количество чисел результирующего канала
	// сумма чисел результирующего канала

	// 5. Читаем числа из результирующего канала
	const Max = 100
	var count int64
	var sum int64

	for v := range chOut {
		sum += v
		count++
		if count == Max {
			cancel()
		}
	}

	inSum := atomic.LoadInt64(&inputSum)
	inCount := atomic.LoadInt64(&inputCount)

	fmt.Println("Количество чисел", inputCount, count)
	fmt.Println("Сумма чисел", inputSum, sum)
	fmt.Println("Разбивка по каналам", amounts)

	// проверка результатов
	if inSum != sum {
		log.Fatalf("Ошибка: суммы чисел не равны: %d != %d\n", inSum, sum)
	}
	if inCount != count {
		log.Fatalf("Ошибка: количество чисел не равно: %d != %d\n", inCount, count)
	}
	var totalByWorkers int64
	for _, v := range amounts {
		totalByWorkers += v
	}
	if totalByWorkers != count {
		log.Fatalf("Ошибка: разделение чисел по каналам неверное\n")
	}
}
