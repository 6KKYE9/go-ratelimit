package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	rate := flag.Float64("rate", 5, "每秒放行多少个")
	burst := flag.Float64("burst", 10, "桶容量，也就是允许的瞬时突发量")
	n := flag.Int("n", 0, "跑多少次请求，0 表示从标准输入按行读")
	wait := flag.Bool("wait", false, "令牌不够时等待而不是直接丢弃")
	flag.Usage = func() {
		fmt.Fprint(os.Stderr, `go-ratelimit - 令牌桶限流器

直接跑 n 次请求看放行情况:
  go-ratelimit -rate 5 -burst 10 -n 30

从标准输入按行限流（每行当一次请求，行内容当 key 分别计数）:
  type urls.txt | go-ratelimit -rate 2 -burst 2

参数:
`)
		flag.PrintDefaults()
	}
	flag.Parse()

	b, err := NewBucket(*rate, *burst)
	if err != nil {
		fmt.Fprintln(os.Stderr, "出错:", err)
		os.Exit(1)
	}

	if *n > 0 {
		runBurst(b, *n, *wait)
		return
	}
	runStdin(*rate, *burst, *wait)
}

func runBurst(b *Bucket, n int, wait bool) {
	start := time.Now()
	pass, drop := 0, 0
	for i := 1; i <= n; i++ {
		if wait {
			d, err := b.Wait(1)
			if err != nil {
				fmt.Fprintln(os.Stderr, "出错:", err)
				os.Exit(1)
			}
			time.Sleep(d)
			pass++
			fmt.Printf("#%d 放行  等了 %v  用时 %v\n", i, d.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
			continue
		}
		if b.Allow() {
			pass++
			fmt.Printf("#%d 放行  剩余令牌 %.2f\n", i, b.Tokens())
		} else {
			drop++
			fmt.Printf("#%d 丢弃\n", i)
		}
	}
	fmt.Printf("\n共 %d 次，放行 %d，丢弃 %d，总耗时 %v\n", n, pass, drop, time.Since(start).Round(time.Millisecond))
}

func runStdin(rate, burst float64, wait bool) {
	k, err := NewKeyLimiter(rate, burst)
	if err != nil {
		fmt.Fprintln(os.Stderr, "出错:", err)
		os.Exit(1)
	}
	sc := bufio.NewScanner(os.Stdin)
	pass, drop := 0, 0
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		if k.Allow(line) {
			pass++
			fmt.Println(line)
		} else {
			drop++
			fmt.Fprintf(os.Stderr, "限流丢弃: %s\n", line)
		}
	}
	if err := sc.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "读输入出错:", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "放行 %d，丢弃 %d，共 %d 个 key\n", pass, drop, k.Size())
}
