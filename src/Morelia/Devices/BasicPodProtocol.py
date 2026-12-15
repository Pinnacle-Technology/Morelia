# local imports
from Morelia.Devices.SerialPorts import PortIO, FindPorts, PacketManager
from Morelia.Commands import CommandSet
from Morelia.packet import ControlPacket, PodPacket
from Morelia.packet.data import DataPacket
from Morelia.exceptions import InvalidChecksumError
import Morelia.packet.conversion as conv

from functools import partial
import logging
import os
import time
import toml
from queue import Empty

_log = logging.getLogger(__name__)

# authorship
__author__      = "Thresa Kelly"
__maintainer__  = "Thresa Kelly"
__credits__     = ["Thresa Kelly", "Seth Gabbert"]
__license__     = "New BSD License"
__copyright__   = "Copyright (c) 2023, Thresa Kelly"
__email__       = "sales@pinnaclet.com"

class Pod : 
    """
    Pod handles basic communication with a generic POD device, including reading and writing 
    packets and packet interpretation. This is the parent class for any device that communcates using the POD protocol.
    
    :param port: Serial port to be opened. For COM ports: "COM9" or 9. For D2XX: serial number string or device index.
    :param baudrate: Baud rate of the opened serial port. Default value is 9600.
    :param device_name: Virtual Name used to indentify device.
    :param use_d2xx: If True, use FTDI D2XX direct USB communication instead of COM port. Requires pylibftdi. Defaults to False.
    """
    

    def __init__(self, port: str|int,  baudrate:int=9600, device_name: str | None = None, use_d2xx: bool = False) -> None : 
        """Runs when an instance of Pod is constructed. It initializes the instance variable for 
        the serial port communication (_port) and for the command handler (_commands).
        """
        
        # Build port name - for D2XX, use the port as-is; for COM ports, use build_port_name
        if use_d2xx:
            self._name = str(port)  # D2XX uses serial numbers/descriptions directly
        else:
            self._name = PortIO.build_port_name(port)
        self._manager = PacketManager(self._name)
        self._baudrate = baudrate

        # initialize serial port 
        self._port = None

        self._port_value = port
        self._use_d2xx = use_d2xx

        # Check if D2XX is requested and available
        if use_d2xx:
            try:
                from Morelia.Devices.SerialPorts import D2XXPortIO, D2XX_AVAILABLE
                if not D2XX_AVAILABLE:
                    raise ImportError("D2XX support requested but pylibftdi is not installed")
            except ImportError as e:
                raise ImportError(f"D2XX support requested but not available: {e}")

        # initialize PortIO object based on if the port is in use or not
        # be extremely careful here, because any process created will inherit file descriptors of Serial Ports
        # For D2XX: defer opening so only the worker opens the device (avoids worker blocking on open).
        if use_d2xx:
            self._port = None
            self._manager.initialize_control_queue()
        elif not PortIO.is_port_in_use(self._port_value):
            # if the port is not in use, then create a PortIO object
            self.open_port()
            self._manager.initialize_control_queue()
        else:
            # otherwise, do not create a PortIO object
            self._port = None

            # register the control queues for the pod device
            self._manager.register_control_queue(self._name)
         
        # save queue to write to device
        self._write_queue = self._manager.obtain_write_queue()

        # save queue to read from device
        self._read_queue = self._manager.obtain_read_queue()

        # create object to handle commands 
        self._commands : CommandSet = CommandSet()

        #set device name.
        self._device_name: str = device_name if device_name else str(port)

        #function that will be used to create new control packets from this device.
        #essentially, this is a curried (partially applied) version of the constructor for ControlPacket.
        #if unfamiliar with partially applied functions, see here: https://docs.python.org/3/library/functools.html#functools.partial
        self._control_packet_factory = partial(ControlPacket, self._commands)

    def open_port(self):
        """Open the port using either PortIO (COM port) or D2XXPortIO (direct USB)."""
        if self._use_d2xx:
            from Morelia.Devices.SerialPorts import D2XXPortIO
            self._port : D2XXPortIO = D2XXPortIO(self._port_value, self._baudrate)
        else:
            self._port : PortIO = PortIO(self._port_value, self._baudrate)
   
    def close_port(self):
        if self._port is not None:
            self._port.close_serial_port()
            self._port = None
        else:
            return
    
    def cleanup(self):
        """
        Clean up resources including closing the port and terminating queue server subprocess.
        """
        self.close_port()
        if hasattr(self, '_manager') and self._manager is not None:
            self._manager.cleanup()

    # functions to get queue values
    def obtain_write_queue(self):
        return self._manager.obtain_write_queue()

    def obtain_read_queue(self):
        return self._manager.obtain_read_queue()

    @staticmethod
    def get_u(u: int) -> int : 
        """Number of hexadecimal characters for an unsigned u-bit value.

        :param u: 8, 16, or 32 bits. Enter any other number for NO_VALUE.

        :return: number of hexadecimal characters for an unsigned u-bit value.
        """
        match u : 
            case  8: return(CommandSet.get_uint8())
            case 16: return(CommandSet.get_uint16())
            case 32: return(CommandSet.get_uint32())
            case  _: return(CommandSet.no_value())

    @property
    def device_name(self) -> str:
        """The virtual device name."""
        return self._device_name

    @device_name.setter
    def device_name(self, name: int) -> None:
        self.device_name = name
    
    @property
    def baudrate(self) -> int:
        return self._baudrate
    
    @baudrate.setter
    def baudrate(self, rate: int) -> None:
        if rate < 0:
            raise ValueError("Cannot set baudrate to a negative value")
        self._baudrate = rate

    @property
    def port(self):
        return self._port_value

    @property
    def port_inst(self):
        return self._port

    @port_inst.setter
    def port_inst(self, value: PortIO | None):
        self._port = value

    @staticmethod
    def choose_port(forbidden:list[str]=[]) -> str : 
        """Checks user's Operating System, and chooses ports accordingly.

        :param forbidden: List of port names that are already used. Defaults to an empty list.

        :return: Name of the port.
        """
        return FindPorts.choose_port(forbidden)

    # ------------ CHECKSUM HANDLING ------------   ------------------------------------------------------------------------------------------------------------------------


    #@staticmethod
    def _validate_checksum(self, msg: bytes) -> bool :
        """Validates the checksum of a given POD packet. The checksum is valid if the calculated checksum 
        from the data matches the checksum written in the packet. 

        :param msg: Bytes message containing a POD packet: STX (1 bytes) + data (? bytes) + checksum (2 bytes) + ETX (1 byte). 

        :return: True if the checksum is correct, false otherwise.

        :raises Exception: msg does not begin with STX or end with ETX. 

        :meta private:
        """
        # ... assume that msg contains STX + packet + csm + ETX. This assumption is good for more all 
        #     pod packets except variable length binary packet
        # get length of POD packet 
        packet_bytes = len(msg)
        # check that packet begins with STX and ends with ETX
        if(    (msg[0].to_bytes(1,'big') != PodPacket.STX) 
            or (msg[packet_bytes-1].to_bytes(1,'big') != PodPacket.ETX)
        ) : 
            raise InvalidChecksumError('Cannot calculate the checksum of an invalid POD packet. The packet must begin with STX and end with ETX.')
        # get message contents excluding STX/ETX
        msg_packet = msg[1:-3]
        msg_csm = msg[-3:-1]
        # calculate checksum from content packet  
        csm_valid = Pod.checksum(msg_packet)
        # return True if checksums match 
        if(msg_csm == csm_valid) :
            return(True)
        else:
            return(False)
    


    @staticmethod
    def checksum(bytes_in: bytes) -> bytes:
        """Calculates the checksum of a given bytes message. This is achieved by summing each byte in the 
        message, inverting, and taking the last byte.

        :param bytes_in: Bytes message containing POD packet data.

        :return: Two ASCII-encoded bytes containing the checksum for ``bytes_in``.
        """
        # sum together all bytes in byteArr
        sum = 0
        for b in bytes_in : 
            sum = sum + b
        # invert and get last byte 
        cs  = ~sum & 0xFF
        # convert int into bytes 
        cs_bytes = conv.int_to_ascii_bytes(cs, 2)
        # return checksum bytes
        return(cs_bytes)


    @staticmethod
    def build_pod_packet_standard(command_number: int, payload:bytes|None=None) -> bytes : 
        """Builds a standard POD packet (control packet) as bytes: STX (1 byte) + command number (4 bytes) \
        + optional packet (? bytes) + checksum (2 bytes)+ ETX (1 bytes).

        :param command_number: Integer representing the command number. This will be converted into a \
        4 byte long ASCII-encoded bytes string.
        :param payload: bytes string containing the payload. Defaults to None.

        :return: Bytes string of a complete standard POD packet.
        """
        # prepare components of packet
        stx = PodPacket.STX                              # STX indicating start of packet (1 byte)
        cmd = conv.int_to_ascii_bytes(command_number, 4)  # command number (4 bytes)
        etx = PodPacket.ETX                              # ETX indicating end of packet (1 byte)
        # build packet with payload 
        if(payload) :
            csm = Pod.checksum(cmd+payload)         # checksum (2 bytes)
            packet = stx + cmd + payload + csm + etx        # pod packet with payload (8 + payload bytes)
        # build packet with NO payload 
        else :
            csm = Pod.checksum(cmd)                 # checksum (2 bytes)
            packet = stx + cmd + csm + etx                  # pod packet (8 bytes)
        # return complete bytes packet
        return(packet)

    
    @staticmethod
    def payload_to_bytes(payload: int|bytes|tuple[int|bytes], arg_sizes: tuple[int]) -> bytes :
        """Converts a payload into a bytes string (assuming that the payload is for a valid command).

            :param payload: Integer, bytes, or tuple containing the payload.
            :param arg_sizes: Tuple of the argument sizes.

            :return: Bytes string of the payload.
        """
        # if integer payload is given ... 
        if(isinstance(payload,int)):
            # convert to bytes of the expected length 
            pld = conv.int_to_ascii_bytes(payload,sum(arg_sizes))
        # if bytes payload is given...
        elif(isinstance(payload, bytes)):
            pld = payload
        # if tuple payload is given...
        else: 
            # build list of bytes payload parts 
            temp_pld = [None]*len(payload)
            for i in range(len(payload)) : 
                if(isinstance(payload[i], int)) :
                    # convert to bytes of the expected length 
                    temp_pld[i] = conv.int_to_ascii_bytes(payload[i],arg_sizes[i])
                else : 
                    # accept bytes payload as given
                    temp_pld[i] = payload[i]
            # concatenate list items
            pld = temp_pld[0]
            for i in range(len(temp_pld)-1):
                pld += temp_pld[i+1]
        # return payload as bytes
        return(pld)
            
    
    # calls the port's initialize control queue function
    def initialize_control_queue(self):
        self._manager.initialize_control_queue()

    # calls the port's register control queue function
    def register_control_queue(self):
        self._manager.register_control_queue()

    def flush_port(self) -> bool : 
        """Reset the input and output serial port buffer.

        :return: True of the buffers are flushed, False otherwise.
        """
        if self._port is None:
            # Port has been closed or was never opened - silently return False
            # This is expected behavior when DataFlow closes the port for multiprocessing
            return False

        return(self._port.flush())
    
    
    def set_baudrate_of_device(self, baudrate: int) -> bool : 
        """If the port is open, it will change the baud rate to the parameter's value.

        :param baudrate: Baud rate to set for the open serial port. 

        :return: True if successful at setting the baud rate, false otherwise.
        """

        #TODO write (or write/read) pod packet to set baudrate of device
        if self._port is None:
            # Port has been closed or was never opened - silently return False
            # This is expected behavior when DataFlow closes the port for multiprocessing
            return False

        # set baudrate of the open COM port. Returns true if successful.
        return(self._port.set_baudrate(baudrate))


    def get_device_commands(self) -> dict[int, list[str|tuple[int]|bool]]:
        """Gets the dictionary containing the class instance's available POD commands.

        :return: Dictionary containing the available commands and their \
                information.Formatted as key(command number) : value([command name, number of argument \
                ASCII bytes, number of return bytes, binary flag ])
        """
        # Get commands from this instance's command dict object 
        return(self._commands.GetCommands())
    
    def test_connection(self, ping_cmd:str|int='PING') -> bool :
        """Tests if a POD device can be read from or written. Sends a PING command. 

        :param ping_cmd: Command name or number to ping. Defaults to 'PING'.

        :return: True for successful connection, false otherwise.
            
        """
        if(not self._commands.does_command_exist(ping_cmd)) : 
            raise Exception('[!] Ping command \''+str(ping_cmd)+'\' does not exist for this POD device.')
        # returns True when connection is successful, false otherwise
        try:
            self.flush_port() # clear out any unread packets 
            w: ControlPacket = self.write_packet(cmd=ping_cmd)
            r: PodPacket = self.read_pod_packet()
        except:   return(False)
        # check that read matches ping write
        if(w ==r ): return(True)
        return(False)
    

    def get_pod_packet(self, cmd: str|int, payload:int|bytes|tuple[int|bytes]=None) -> bytes :
        """Builds a POD packet and writes it to a POD device via COM port. If an integer payload is give, \
        the method will convert it into a bytes string of the length expected by the command. If a bytes \
        payload is given, it must be the correct length. 

        :param cmd: Command number. 
        :param payload: None when there is no payload. If there is a payload, set to an integer value, bytes string, or tuple. Defaults to None.

        :return: Bytes string of the POD packet. 
        """

        # return False if command is not valid
        if(not self._commands.does_command_exist(cmd)) : 
            raise Exception('POD command does not exist.')
        # get command number 
        if(isinstance(cmd,str)):
            cmd_num : int = self._commands.command_number_from_name(cmd)
        else: 
            cmd_num : int = cmd
        # get length of expected paylaod 
        arg_sizes = self._commands.argument_hex_char(cmd_num)
        # check if command requires a payload
        if( sum(arg_sizes) > 0 ): 
            # raise exception if command is invalid
            self._commands.validate_command(cmd_num, payload)
            # get payload in bytes
            pld = Pod.payload_to_bytes(payload, arg_sizes)
        else :
            pld = None
        # build POD packet 
        packet = Pod.build_pod_packet_standard(cmd_num, payload=pld)
        # return complete packet 
        return(packet)
    
    def write_read(self, cmd: str|int, payload:int|bytes|tuple[int|bytes]=None, validate_checksum:bool=True, timeout_sec: int|float = 5) -> PodPacket :
        """
        Writes a command with optional payload to POD device, then reads (once) the device response.

        :param cmd: Command number. 
        :param payload: None when there is no payload. If there is a payload, set to an integer value or a bytes string. Defaults to None.
        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.
        :param timeout_sec: Time to wait for device to return a packet.

        :raises TimeoutError: If the device does not respond within the specified timeout.
        
        :return: POD packet beginning with STX and ending with ETX. This may \
                be a control packet, data packet, or an unformatted packet (STX+something+ETX). 
        """
        _log.debug("Sending %s via %s (timeout %s s)", cmd,
                   type(self._port).__name__ if self._port is not None else "control queue", timeout_sec)
        #flushes leftover data in case of interrupt
        if self._port is not None:
            self.flush_port()

        #writes packet to the device (or queue)
        self.write_packet(cmd, payload)

        if isinstance(cmd, str):
            expected_cmd_num = self._commands.command_number_from_name(cmd)
        else:
            expected_cmd_num = cmd
        
        start = time.time()
        discarded = 0
        last_error = None
        #if port exists,
        if self._port is not None:

            #loops until it finds a control packet, and returns the found control packet.
            #discard bad-checksum/stray packets (e.g. data packet or sync) so we only return a valid control response.
            while time.time() - start < timeout_sec:
                try:
                    packet = self.read_pod_packet(validate_checksum, timeout_sec)
                except Exception as exc:
                    # Keep retrying until the deadline. Log only the first read
                    # error and a final summary, even with a noisy connection.
                    if last_error is None:
                        _log.debug("%s read failed: %r", cmd, exc)
                    last_error = exc
                    discarded += 1
                    continue

                if isinstance(packet, ControlPacket):
                    _log.debug("%s response command=%s expected=%s after %.3f s, discarded=%d",
                               cmd, packet.command_number, expected_cmd_num, time.time() - start, discarded)
                    return packet

                discarded += 1

        #if port does not exist,
        else:

            #poll at the read queue until timeout
            while time.time() - start < timeout_sec:

                try:
                    raw_packet = self._read_queue.get_nowait()
                except Empty:
                    continue
                
                if isinstance(raw_packet, bytes):
                    # reconstruct packet from bytes read from read queue
                    packet = ControlPacket(self._commands, raw_packet)
                
                    # if the command number is the expected command number, return packet
                    if isinstance(packet, ControlPacket):
                        if packet.command_number == expected_cmd_num:
                            return packet
                    else:
                        #print if error occurs in reconstructing packet (number of bytes not expected for Control Packet)
                        print(f"Reconstructed packet is not a ControlPacket: {type(packet)}")
                else:
                    #print if error occurs in data type of data within queue
                    print(f"[!] Got invalid packet of type {type(raw_packet)} and size {len(raw_packet) if isinstance(raw_packet, bytes) else 'N/A'}")
        
        _log.debug("%s timed out after %.3f s, discarded=%d, last read error=%r",
                   cmd, time.time() - start, discarded, last_error)
        #raise error on timeout
        raise TimeoutError(f"Did not receive expected control response to command {cmd}")
        
    def write_packet(self, cmd: str|int, payload:int|bytes|tuple[int|bytes]=None) -> ControlPacket:
        """Builds a POD packet and writes it to the POD device. 

        :param cmd: Command number.
        :param payload: None when there is no payload. If there is a payload, set to an integer value, bytes string, or tuple. Defaults to None.

        :return: Packet that was written to the POD device.
        """
        # POD packet 
        packet = self.get_pod_packet(cmd, payload)
        # write packet to serial port 
        # changes from develop debug to allow for sending packets without DataFlow
        '''if self._port is None:
            if PortIO.is_port_in_use(self._port_value):
                self.open_port()
                self._port.write(packet)
                self.close_port()
        else:
            self._port.write(packet)'''
        # returns packet that was written
        
        #if port exists, write to the port using PortIO
        if self._port is not None:
            self._port.write(packet)
        #otherwise, place into the queue to write to serial port in a non-blocking manner
        #use 'finally' to ensure write occurs even on interrupt signal
        else:
            try:
                pass
            finally:
                self._write_queue.put_nowait(packet)
        return ControlPacket(self._commands, packet)
    
    def check_write_queue(self) -> None:
        """Checks the queue for packets and writes them to the device if they exist.
        """
        if self._port is None:
            return
        try:
            # obtain a packet from the queue (non-blocking)
            item = self._write_queue.get_nowait()

            # write the item to the serial port
            self._port.write(item)
        #if empty, return
        except Empty:
            return
        except Exception as e:
            # Handle write timeouts and other serial errors gracefully
            # Log the error but don't crash - the queue will retry on next iteration
            # This prevents the background thread from dying on intermittent timeouts
            import sys
            error_type = type(e).__name__
            if 'Timeout' in error_type or 'timeout' in str(e).lower():
                # Write timeout - device may be busy, skip this packet and continue
                # The packet is lost but the thread continues running
                pass
            else:
                # Other errors - log but continue
                print(f"Warning: Error writing to serial port in check_write_queue: {error_type}: {e}", file=sys.stderr)

    def read_pod_packet(self, validate_checksum:bool=True, timeout_sec: int|float = 5) -> PodPacket :
        """Reads a complete POD packet, either in standard or binary format, beginning with STX and \
        ending with ETX. Reads first STX and then starts recursion. 

        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.
        :param timeout_sec: Time in seconds to wait for serial data. Defaults to 5. 

        :return: POD packet beginning with STX and ending with ETX. This may be a \
        control packet, data packet, or an unformatted packet (STX+something+ETX). 
        """
        # read until STX is found

        if self._port is None:
            raise TypeError("PortIO object does not exist!")

        b = None
        while b != PodPacket.STX:
            b = self._port.read(1, timeout_sec)  # read next byte
            if b is None or len(b) == 0:
                raise TimeoutError("No data received from device within timeout (waiting for STX)")

        # continue reading packet
        packet = self._read_pod_packet_recursive(validate_checksum=validate_checksum)
        # return final packet
        return packet

      
    def _read_pod_packet_recursive(self, validate_checksum:bool=True) -> PodPacket : 
        """Reads the command number. If the command number ends in ETX, the packet is returned. \
        Next, it checks if the command is allowed. Then, it checks if the command is standard or \
        binary and reads accordingly, then returns the packet.

        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.

        :return: POD packet beginning with STX and ending with ETX. This may be a \
        control packet, data packet, or an unformatted packet (STX+something+ETX). 
        """
        # start packet with STX
        packet: bytes = PodPacket.STX
        # read next 4 bytes of the command number 
        cmd: bytes = self._read_get_command(validate_checksum=validate_checksum)
        packet += cmd 
        # return packet if cmd ends in ETX
        if(cmd[len(cmd)-1].to_bytes(1,'big') == PodPacket.ETX) : 
            return(PodPacket(packet))
        # determine the command number
        cmd_num: int = conv.ascii_bytes_to_int(cmd)
        # check if command number is valid
        if( not self._commands.does_command_exist(cmd_num) ) :
            raise Exception('Cannot read an invalid command: ', cmd_num)
        # then check if it is standard or binary
        if( self._commands.is_command_binary(cmd_num) ) : # binary read
            packet: DataPacket = self._read_binary(pre_packet=packet, validate_checksum=validate_checksum)
        else : # standard read
            packet: ControlPacket = self._read_standard(pre_packet=packet, validate_checksum=validate_checksum)
        # return packet
        return(packet)

    def _read_get_command(self, validate_checksum:bool=True) -> bytes : 
        """Reads one byte at a time up to 4 bytes to get the ASCII-encoded bytes command number. For each \
        byte read, it can (1) start the recursion over if an STX is found, (2) returns if ETX is found, or \
        (3) continue building the command number. 

        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.

        :return: 4 byte long string containing the ASCII-encoded command number.
        """
        # initialize 
        cmd = None
        cmd_counter = 0
        # read next 4 bytes to get command number
        while(cmd_counter < 4) : 
            # read next byte 
            b = self._port.read(1)
            cmd_counter += 1
            # build command packet 
            if(cmd == None) : 
                cmd = b
            else : 
                cmd += b
            # start over if STX is found 
            if(b == PodPacket.STX ) : 
                #TODO: check what is happening here, since this is not a return statement
                self._read_pod_packet_recursive(validate_checksum=validate_checksum)
            # return if ETX is found
            if(b == PodPacket.ETX ) : 
                return(cmd)
        # return complete 4 byte long command packet
        return(cmd)

    def _read_to_etx(self, validate_checksum:bool=True) -> bytes : 
        """Reads one byte at a time until an ETX is found. It will restart the recursive read if an STX \
        is found anywhere. 

        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.

        :returns: Bytes string ending with ETX.
        """

        if self._port is None:
            raise TypeError("PortIO object does not exist!")

        # initialize 
        packet = None
        b = None
        # stop reading after finding ETX
        while(b != PodPacket.ETX) : 
            # read next byte
            b = self._port.read(1)
            # build packet 
            if(packet == None) : 
                packet = b
            else : 
                packet += b
            # start over if STX
            if(b == PodPacket.STX) : 
                #TODO: check what is happening here, since this is not a return statement
                self._read_pod_packet_recursive(validate_checksum=validate_checksum)
        # return packet
        return(packet)

    def _read_standard(self, pre_packet: bytes, validate_checksum:bool=True) -> ControlPacket:
        """Reads the payload, checksum, and ETX. Then it builds the complete standard (control) POD packet in bytes. 

        :param pre_packet: Bytes string containing the beginning of a POD packet: STX (1 byte) + command number (4 bytes).
        :param validate_checksum: Set to True to validate the checksum. Set to False to skip validation. Defaults to True.

        :return: Complete standard POD packet.
        """
        # read until ETX 
        packet = pre_packet + self._read_to_etx(validate_checksum=validate_checksum)
        # check for valid  
        if(validate_checksum) :
            if( not self._validate_checksum(packet) ) :
                raise Exception('Bad checksum for standard POD packet read.')
        # return packet
        return self._control_packet_factory(packet)


    def _read_binary(self, pre_packet: bytes, validate_checksum:bool=True) -> DataPacket :
        """Reads the remaining part of the variable-length binary packet. It first reads the standard \
        packet (pre_packet+payload+checksum+ETX). Then it determines how long the binary packet is from the \
        payload of the standard POD packet and reads that many bytes. It then reads to ETX to get the \
        checksum+ETX. 

        :param pre_packet: Bytes string containing the beginning of a POD packet: STX (1 byte) + command number (4 bytes)
        :param validate_checksum:  Set to True to validate the checksum. Set to False to skip validation. Defaults to True.

        :return: Variable-length data POD packet.
        """

        if self._port is None:
            raise TypeError("PortIO object does not exist!")

        # Variable binary packet: contain a normal POD packet with the binary command, 
        #   and the payload is the length of the binary portion. The binary portion also 
        #   includes an ASCII checksum and ETX.        
        # read standard POD packet 
        start_packet: ControlPacket = self._read_standard(pre_packet, validate_checksum=validate_checksum)
        # get length of binary packet 
        num_of_binary_bytes: int = start_packet.payload[0]
        # read binary packet
        binary_msg = self._port.read(num_of_binary_bytes)
        # read csm and etx
        binary_end = self._read_to_etx(validate_checksum=validate_checksum)
        # build complete message
        packet = start_packet.raw_packet + binary_msg + binary_end
        # check if checksum is correct 
        if(validate_checksum):
            csm_calc = Pod.checksum(binary_msg)
            csm = binary_end[0:2]
            if(csm != csm_calc) : 
                raise Exception('Bad checksum for binary POD packet read.')
        # return complete variable length binary packet
        return DataPacket(packet)

    def get_dict(self):
        """Obtains pod __init__ argument values to use for process pickling"""
        return {
            'port_value': self.port,
            'baudrate': self.baudrate,
            'device_name': self.device_name
        }

    # ------------ TOML CONFIGURATION ------------ ------------------------------------------------------------------------------------------------------------------------

    def set_config(self, folder_path: str):
        """Load an experiment configuration folder, match this device by ID and name,
        apply the referenced device config TOML, and validate the result.

        Requires that the subclass provides ``id``, ``pod_type``, and
        ``validate_config`` (available on :class:`AcquisitionDevice` and its
        subclasses).

        :param folder_path: Path to the experiment configuration folder.
        """
        experiment_config = None
        for fname in os.listdir(folder_path):
            if fname.endswith(".toml"):
                full_path = os.path.join(folder_path, fname)
                data = toml.load(full_path)
                if "experiment" in data.get("title", "").lower():
                    experiment_config = data
                    break
        if experiment_config is None:
            raise FileNotFoundError("No experiment config found.")

        try:
            device_id = self.id
        except Exception as e:
            raise ValueError(f"Failed to get device ID: {e}")

        matched_device = None
        for device in experiment_config.get("devices", []):
            config_device_id = device.get("device_id")
            config_device_name = device.get("device_name")
            if str(config_device_id) == str(device_id) and config_device_name == self._device_name:
                matched_device = device
                break

        if not matched_device:
            raise ValueError("No matching device found in experiment config.")

        config_filename = matched_device.get("config_file")
        if not config_filename:
            raise ValueError("Device config file name not specified.")

        config_path = os.path.join(folder_path, config_filename)
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Config file '{config_filename}' not found.")

        config_data = toml.load(config_path)

        self.apply_config(config_data)

        diffs = self.validate_config(config_data)
        if diffs:
            print("Config differences found:")
            for k, (expected, actual) in diffs.items():
                print(f"  {k}: expected={expected}, actual={actual}")
        else:
            print("Config validation passed.")

    def apply_config(self, config: dict):
        """Recursively apply a device configuration dictionary by invoking
        property setters discovered via the MRO.

        Keys listed in *skip_keys* (determined per device type) are ignored.

        :param config: Device configuration dictionary (e.g. loaded from TOML).
        """
        device_type = type(self).__name__
        skip_keys_map = {
            "Pod8206HR": {"title", "filename", "filter_config", "ttl_port"},
            "Pod8401HR": {"title", "filename", "Gain", "High-pass"},
        }
        skip_keys = skip_keys_map.get(device_type, {"title", "filename"})
        self._apply_config_recursive(config, skip_keys)

    def _apply_config_recursive(self, config: dict, skip_keys: set | None = None):
        """Walk *config* and set matching properties on this device.

        :param config: (Possibly nested) configuration dictionary.
        :param skip_keys: Property names to skip.
        """
        if skip_keys is None:
            skip_keys = set()

        for prop, prop_value in config.items():
            if prop in skip_keys:
                continue

            if isinstance(prop_value, dict):
                setter_exists = (
                    hasattr(self.__class__, prop)
                    and isinstance(getattr(self.__class__, prop), property)
                    and getattr(self.__class__, prop).fset is not None
                )
                if setter_exists:
                    try:
                        setattr(self, prop, prop_value)
                    except Exception as e:
                        print(f"[CONFIG] Failed to set {prop}: {e}")
                else:
                    self._apply_config_recursive(prop_value, skip_keys)
                continue

            if isinstance(prop_value, str):
                if prop_value.isdigit():
                    prop_value = int(prop_value)
                else:
                    try:
                        prop_value = float(prop_value) if "." in prop_value else prop_value
                    except Exception:
                        pass

            class_attr = None
            for cls in type(self).__mro__:
                candidate = getattr(cls, prop, None)
                if candidate is not None:
                    class_attr = candidate
                    break

            if isinstance(class_attr, property) and class_attr.fset is not None:
                try:
                    setattr(self, prop, prop_value)
                except Exception as e:
                    print(f"[CONFIG] Failed to set {prop} to {prop_value}: {e}")

    def get_config(self, folder_path: str, filename: str | None = None):
        """Read all configured properties from the device and write them to a
        TOML file.

        Requires that the subclass provides ``id``, ``pod_type``, and
        ``get_combined_property_map`` (available on :class:`AcquisitionDevice`
        and its subclasses).

        :param folder_path: Folder in which to save the generated TOML file.
        :param filename: Optional filename; defaults to ``<device_name>_config.toml``.
        """
        os.makedirs(folder_path, exist_ok=True)

        device_type = type(self).__name__
        device_name = self._device_name

        if filename is None:
            filename = f"{device_name}_config.toml"
        elif not filename.endswith(".toml"):
            filename += ".toml"

        full_path = os.path.join(folder_path, filename)

        config_data = self._collect_config()
        config_data["title"] = f"{device_type} Device Configuration File"
        config_data["filename"] = filename

        with open(full_path, "w") as f:
            toml.dump(config_data, f)

        print(f"Config saved to {full_path}")

    def _collect_config(self) -> dict:
        """Collect current property values according to this device's property
        map and return them as a nested dictionary suitable for TOML output."""
        result = {}
        prop_map = self.get_combined_property_map()
        self._collect_from_map(result, prop_map)
        return result

    def _collect_from_map(self, output_dict: dict, mapping: dict):
        """Recursively traverse *mapping* and populate *output_dict* with
        values fetched from the corresponding property getters.

        :param output_dict: Dictionary to populate.
        :param mapping: Nested property name mapping.
        """
        for logical_key, value in mapping.items():
            if isinstance(value, dict):
                output_dict[logical_key] = {}
                self._collect_from_map(output_dict[logical_key], value)
            else:
                prop_name = value
                class_attr = getattr(self.__class__, prop_name, None)
                if not isinstance(class_attr, property) or class_attr.fget is None:
                    continue
                try:
                    prop_value = getattr(self, prop_name)
                    output_dict[logical_key] = prop_value
                except Exception as e:
                    print(f"[CONFIG] Failed to read {prop_name}: {e}")
