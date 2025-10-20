package mq

import (
	"log"
)

var done chan bool

// 假定 channel 在别处初始化：mq.channel = ...（连接并打开 channel）
// 在本文件中声明以避免编译报错

// StartConsume : 接收消息
func StartConsume(qName, cName string, callback func(msg []byte) bool) {
	msgs, err := channel.Consume(
		qName,
		cName,
		true,  // 自动应答
		false, // 非唯一的消费者
		false, // rabbitMQ只能设置为false
		false, // noWait, false表示会阻塞直到有消息过来
		nil)
	if err != nil {
		log.Fatal(err)
		return
	}

	done = make(chan bool)

	go func() {
		// 循环读取channel的数据
		for d := range msgs {
			processErr := callback(d.Body)
			if processErr {
				// TODO: 将任务写入错误队列，待后续处理
			}
		}
	}()

	// 接收done的信号, 没有信息过来则会一直阻塞，避免该函数退出
	<-done

	// 关闭通道（忽略返回的 error，保持最小改动；如需处理可改为 err := channel.Close()）
	_ = channel.Close()
}

// StopConsume : 停止监听队列
func StopConsume() {
	if done != nil {
		done <- true
	}
}
